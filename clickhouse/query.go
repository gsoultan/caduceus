// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"os"
	"sort"
)

// Query runs sql and returns its rows, which must be closed. args bind to
// the statement's ? placeholders, in order, or, given with Named, to its
// {name:Type} parameters. The server binds them: they are never
// interpolated into the SQL.
func (c *Conn) Query(ctx context.Context, sql string, args ...any) (*Rows, error) {
	t := c.config.Tracer
	if t == nil {
		return c.query(ctx, sql, args)
	}
	ctx = t.TraceQueryStart(ctx, c, traceStart(sql, args))
	r, err := c.query(ctx, sql, args)
	if err != nil || r.done {
		t.TraceQueryEnd(ctx, c, TraceQueryEndData{Err: err})
		return r, err
	}
	r.traced = func(err error) { t.TraceQueryEnd(ctx, c, TraceQueryEndData{Err: err}) }
	return r, nil
}

// query is Query without its tracer.
func (c *Conn) query(ctx context.Context, sql string, args []any) (*Rows, error) {
	if err := c.enter(ctx); err != nil {
		return nil, err
	}
	r := &Rows{c: c, b: &c.result, row: -1}
	if err := c.sendQuery(ctx, sql, args); err != nil {
		c.leave()
		return nil, err
	}
	if err := r.begin(); err != nil {
		return nil, err
	}
	return r, nil
}

// QueryRow runs sql for its first row.
func (c *Conn) QueryRow(ctx context.Context, sql string, args ...any) *Row {
	rows, err := c.Query(ctx, sql, args...)
	return &Row{rows: rows, err: err}
}

// Exec runs sql, reading and discarding any rows it returns.
func (c *Conn) Exec(ctx context.Context, sql string, args ...any) (Result, error) {
	t := c.config.Tracer
	if t == nil {
		return c.exec(ctx, sql, args)
	}
	ctx = t.TraceQueryStart(ctx, c, traceStart(sql, args))
	result, err := c.exec(ctx, sql, args)
	t.TraceQueryEnd(ctx, c, TraceQueryEndData{RowsAffected: result.RowsAffected(), Err: err})
	return result, err
}

// exec is Exec without its tracer.
func (c *Conn) exec(ctx context.Context, sql string, args []any) (Result, error) {
	if err := c.enter(ctx); err != nil {
		return Result{}, err
	}
	defer c.leave()
	if err := c.sendQuery(ctx, sql, args); err != nil {
		return Result{}, err
	}
	if err := c.drain(&c.aside); err != nil {
		return Result{}, err
	}
	return Result{progress: c.progress}, nil
}

// drain reads packets to the end of the exchange.
func (c *Conn) drain(b *block) error {
	for {
		packet, err := c.receive(b)
		if err != nil {
			return err
		}
		if packet == serverEndOfStream {
			c.idle()
			return nil
		}
	}
}

// sendQuery sends a Query packet, and the empty block that says no external
// tables follow.
func (c *Conn) sendQuery(ctx context.Context, sql string, args []any) error {
	return c.sendQueryFor(ctx, sql, args, false)
}

// sendQueryFor sends a Query packet; batch says it starts a Batch's INSERT,
// which goes with async_insert off unless a setting says otherwise. A Batch
// already gathers its rows into blocks, which is what an asynchronous insert
// is for, and the server holding each block back for up to
// async_insert_busy_timeout_max_ms (200 ms) before it writes it, as ClickHouse
// 25 and later do by default, makes a batch of 10,000 rows take 60 ms
// instead of 4.
func (c *Conn) sendQueryFor(ctx context.Context, sql string, args []any, batch bool) error {
	query, params, err := c.binder.bind(sql, args, c.revision >= revParameters)
	if err != nil {
		return err
	}
	if c.preamble == nil {
		c.preamble = c.appendPreamble(nil)
		c.postamble = c.appendPostamble(nil)
	}
	options, _ := ctx.Value(queryOptionsKey{}).(*queryOptions)
	b := appendUvarint(c.wbuf[:0], clientQuery)
	if options != nil {
		b = appendString(b, options.id)
	} else {
		b = appendString(b, "")
	}
	b = append(b, c.preamble...)
	switch {
	case options != nil && options.settings != nil:
		b = append(b, encodeSettings(merged(c.config.Settings, options.settings), batch)...)
	case batch && c.batchSettings != nil:
		b = append(b, c.batchSettings...)
	default:
		b = append(b, c.settings...)
	}
	b = append(b, c.postamble...)
	b = appendString(b, query)
	if c.revision >= revParameters {
		b = append(b, params...)
	}
	c.wbuf = c.appendEmptyBlock(b)
	return c.send()
}

// appendPreamble appends what every Query packet of the connection carries
// between its id and its settings: the client's description.
func (c *Conn) appendPreamble(b []byte) []byte {
	rev := c.revision
	b = append(b, queryKindInitial)
	b = appendString(b, "")          // initial user
	b = appendString(b, "")          // initial query id
	b = appendString(b, "0.0.0.0:0") // initial address
	if rev >= revInitialQueryStart {
		b = appendUint64(b, 0)
	}
	b = append(b, interfaceTCP)
	b = appendString(b, "") // OS user
	b = appendString(b, hostname)
	b = appendString(b, clientName)
	b = appendUvarint(b, clientVersionMajor)
	b = appendUvarint(b, clientVersionMinor)
	b = appendUvarint(b, clientRevision)
	if rev >= revQuotaKeyInClient {
		b = appendString(b, "")
	}
	if rev >= revDistributedDepth {
		b = appendUvarint(b, 0)
	}
	if rev >= revVersionPatch {
		b = appendUvarint(b, clientVersionPatch)
	}
	if rev >= revOpenTelemetry {
		b = append(b, 0)
	}
	if rev >= revParallelReplicas {
		b = appendUvarint(b, 0)
		b = appendUvarint(b, 0)
		b = appendUvarint(b, 0)
	}
	return b
}

// appendPostamble appends what every Query packet carries between its
// settings and its SQL: the stage and the compression.
func (c *Conn) appendPostamble(b []byte) []byte {
	if c.revision >= revInterserverSecret {
		b = appendString(b, "")
	}
	b = appendUvarint(b, stageComplete)
	if c.compress {
		return appendUvarint(b, 1)
	}
	return appendUvarint(b, 0)
}

func appendBlockInfo(b []byte) []byte {
	b = append(b, 1, 0)                      // is_overflows: false
	b = append(b, 2, 0xff, 0xff, 0xff, 0xff) // bucket_num: -1
	return append(b, 0)
}

// encodeSettings encodes settings as a Query packet carries them, each
// flagged important, so that a misspelled one is an error rather than
// ignored, and the list ended by an empty name.
func encodeSettings(settings map[string]string, batch bool) []byte {
	names := make([]string, 0, len(settings))
	for name := range settings {
		names = append(names, name)
	}
	sort.Strings(names)
	var b []byte
	for _, name := range names {
		b = appendString(b, name)
		b = appendUvarint(b, settingFlagImportant)
		b = appendString(b, settings[name])
	}
	// JSON columns come as their text, which the driver reads, rather than
	// in the layout of their paths. Not flagged important, so that a server
	// that has no JSON type, and no such setting, ignores it.
	// Its 64-bit integers as numbers, not strings, as the type has them.
	for _, s := range [...][2]string{{settingJSONAsString, "1"}, {settingJSONQuote64, "0"}, {settingAsyncInsert, "0"}} {
		if s[0] == settingAsyncInsert && !batch {
			continue
		}
		if _, ok := settings[s[0]]; !ok {
			b = appendString(b, s[0])
			b = appendUvarint(b, 0)
			b = appendString(b, s[1])
		}
	}
	return appendString(b, "")
}

// settingJSONAsString asks for JSON columns as text.
const (
	settingJSONAsString = "output_format_native_write_json_as_string"
	settingJSONQuote64  = "output_format_json_quote_64bit_integers"
	// settingAsyncInsert, sent off with a Batch's INSERT, not flagged
	// important so that a server older than 21.11, which has no such
	// setting, ignores it.
	settingAsyncInsert = "async_insert"
)

// hostname is the client's host name, which the server's query log records.
var hostname, _ = os.Hostname()
