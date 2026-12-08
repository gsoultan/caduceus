// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"
)

// QueryOption changes how one statement runs. Pass options among a query's
// arguments; they are not bound to markers.
type QueryOption interface{ apply(*queryOptions) }

type queryOptions struct {
	consistency       Consistency
	serialConsistency Consistency
	pageSize          int
	pageState         []byte
	onePage           bool
	timestamp         int64
	hasTimestamp      bool
	idempotent        bool
	host              string
	tracing           bool
}

// flags are the request header's flags the options ask for.
func (o *queryOptions) flags() byte {
	if o.tracing {
		return flagTracing
	}
	return 0
}

type optionFunc func(*queryOptions)

func (f optionFunc) apply(o *queryOptions) { f(o) }

// WithConsistency sets the statement's consistency level.
func WithConsistency(c Consistency) QueryOption {
	return optionFunc(func(o *queryOptions) { o.consistency = c })
}

// WithSerialConsistency sets the serial consistency of a lightweight
// transaction.
func WithSerialConsistency(c Consistency) QueryOption {
	return optionFunc(func(o *queryOptions) { o.serialConsistency = c })
}

// WithPageSize sets the rows a page holds; a negative size asks for every
// row at once.
func WithPageSize(n int) QueryOption {
	return optionFunc(func(o *queryOptions) { o.pageSize = n })
}

// WithPageState starts reading at a page that Iter.PageState gave, and
// reads that page alone: a caller paging by hand asks for each.
func WithPageState(state []byte) QueryOption {
	return optionFunc(func(o *queryOptions) { o.pageState, o.onePage = state, true })
}

// OnePage reads the first page alone; Iter.PageState then says where the
// next begins.
func OnePage() QueryOption {
	return optionFunc(func(o *queryOptions) { o.onePage = true })
}

// WithTimestamp sets the write timestamp instead of the server's clock.
func WithTimestamp(t time.Time) QueryOption {
	return optionFunc(func(o *queryOptions) { o.timestamp, o.hasTimestamp = t.UnixMicro(), true })
}

// Idempotent marks a write safe to run again on another node when its
// connection fails before the answer. Reads are taken to be idempotent.
func Idempotent() QueryOption {
	return optionFunc(func(o *queryOptions) { o.idempotent = true })
}

// WithTracing asks the node to trace the statement; Iter.TraceID then
// names the trace, which Session.Trace reads.
func WithTracing() QueryOption {
	return optionFunc(func(o *queryOptions) { o.tracing = true })
}

// OnHost sends the statement to one node, by its address as Hosts lists
// it, with no fallback: for reading a node's own system tables.
func OnHost(addr string) QueryOption {
	return optionFunc(func(o *queryOptions) { o.host = addr })
}

func (s *Session) options(args []any) ([]any, queryOptions) {
	o := queryOptions{consistency: s.config.Consistency, serialConsistency: s.config.SerialConsistency, pageSize: s.config.PageSize}
	var values []any
	for _, a := range args {
		if opt, ok := a.(QueryOption); ok {
			opt.apply(&o)
			continue
		}
		values = append(values, a)
	}
	return values, o
}

// Exec runs a statement and discards any rows. Arguments bind to its ?
// markers in order; a statement with arguments is prepared once on each
// connection and then executed by its id.
func (s *Session) Exec(ctx context.Context, cql string, args ...any) error {
	it := s.Query(ctx, cql, args...)
	return it.Close()
}

// Query runs a statement and returns its rows, paged through as Next
// reaches the end of each page. The Iter must be closed.
func (s *Session) Query(ctx context.Context, cql string, args ...any) *Iter {
	values, opts := s.options(args)
	it := &Iter{s: s, ctx: ctx, cql: cql, args: values, opts: opts}
	it.fetch()
	return it
}

// QueryRow runs a statement for its first row.
func (s *Session) QueryRow(ctx context.Context, cql string, args ...any) *Row {
	return &Row{it: s.Query(ctx, cql, append(args, OnePage())...)}
}

// Row is QueryRow's result.
type Row struct{ it *Iter }

// Scan reads the first row into dest, or returns ErrNotFound.
func (r *Row) Scan(dest ...any) error {
	defer r.it.Close()
	if !r.it.Next() {
		if err := r.it.Close(); err != nil {
			return err
		}
		return ErrNotFound
	}
	return r.it.Scan(dest...)
}

// Iter reads a query's rows.
type Iter struct {
	s    *Session
	ctx  context.Context
	cql  string
	args []any
	opts queryOptions

	res      *result
	err      error
	done     bool
	warnings []string
	applied  *bool
	traceIDs []UUID
}

// fetch runs the statement for the next page.
func (it *Iter) fetch() {
	res, err := it.s.execute(it.ctx, it.cql, it.args, &it.opts)
	if err != nil {
		it.err = err
		it.done = true
		return
	}
	it.res = res
	it.warnings = append(it.warnings, res.warnings...)
	if res.traceID != (UUID{}) {
		it.traceIDs = append(it.traceIDs, res.traceID)
	}
	if res.kind != resultRows {
		it.done = true
	}
}

// Next advances to the next row, fetching the next page if need be.
func (it *Iter) Next() bool {
	for {
		if it.err != nil || it.res == nil {
			return false
		}
		if it.res.next() {
			return true
		}
		if it.res.err != nil {
			it.err = it.res.err
			return false
		}
		state := it.res.meta.pageState
		if len(state) == 0 || it.opts.onePage || it.done {
			it.done = true
			return false
		}
		it.opts.pageState = state
		it.fetch()
	}
}

// Columns describe the rows.
func (it *Iter) Columns() []Column {
	if it.res == nil {
		return nil
	}
	return it.res.meta.columns
}

// Scan reads the current row's columns into dest, one pointer per column;
// a nil pointer skips a column. Each value decodes into the pointer's type
// where the types agree: a CQL int into any Go integer it fits, text into
// a string, a timestamp or date into a time.Time, a time into a
// time.Duration, a uuid or timeuuid into a UUID, a list or set into a slice,
// a map into a map, a user-defined type into a struct (by cql tag or
// lower-cased field name) or map[string]any, a tuple into a slice or
// struct, and anything into *any as Values gives it.
func (it *Iter) Scan(dest ...any) error {
	if it.res == nil || it.res.row == nil {
		return errors.New("cassandra: Scan called without a row")
	}
	cols := it.res.meta.columns
	if len(dest) != len(cols) {
		return fmt.Errorf("cassandra: %d destinations for %d columns", len(dest), len(cols))
	}
	for i := range dest {
		if err := scanValue(&cols[i].Type, it.res.row[i], dest[i]); err != nil {
			return fmt.Errorf("cassandra: column %s: %w", cols[i].Name, err)
		}
	}
	return nil
}

// Values returns the current row's values: string for ascii and text,
// int64, int32, int16 and int8 for bigint and counter, int, smallint and
// tinyint, *big.Int for varint, Decimal, float64 and float32, bool, []byte
// for blob, time.Time for timestamp and date (UTC), time.Duration for time,
// Duration, UUID, net.IP, []any for list, set and tuple, map[any]any for a
// map, map[string]any for a user-defined type, []float32 for a vector of
// floats, and nil for null.
func (it *Iter) Values() ([]any, error) {
	if it.res == nil || it.res.row == nil {
		return nil, errors.New("cassandra: Values called without a row")
	}
	cols := it.res.meta.columns
	out := make([]any, len(cols))
	for i := range cols {
		v, err := decode(&cols[i].Type, it.res.row[i])
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// MapScan returns the current row as a map from column name to value.
func (it *Iter) MapScan() (map[string]any, error) {
	values, err := it.Values()
	if err != nil {
		return nil, err
	}
	m := make(map[string]any, len(values))
	for i, c := range it.res.meta.columns {
		m[c.Name] = values[i]
	}
	return m, nil
}

// PageState is where the page after the current one begins, nil after
// the last; with OnePage, pass it to WithPageState for the next page.
func (it *Iter) PageState() []byte {
	if it.res == nil {
		return nil
	}
	return it.res.meta.pageState
}

// TraceID names the trace of the query's last page read, with
// WithTracing; zero without.
func (it *Iter) TraceID() UUID {
	if len(it.traceIDs) == 0 {
		return UUID{}
	}
	return it.traceIDs[len(it.traceIDs)-1]
}

// TraceIDs name the traces of every page read, with WithTracing.
func (it *Iter) TraceIDs() []UUID { return it.traceIDs }

// Warnings are the warnings the server sent with the query's pages.
func (it *Iter) Warnings() []string { return it.warnings }

// Err is the error that ended the rows, if any.
func (it *Iter) Err() error { return it.err }

// Close ends reading and returns any error.
func (it *Iter) Close() error {
	it.done = true
	if it.res != nil {
		it.res.row = nil
		it.res.rows = 0
	}
	return it.err
}

// result is a RESULT response.
type result struct {
	kind     int32
	meta     metadata
	rows     int // left to read
	body     reader
	row      [][]byte
	err      error
	keyspace string
	warnings []string
	traceID  UUID
}

func parseResult(f frame) (*result, error) {
	if f.opcode != opResult {
		return nil, fmt.Errorf("cassandra: unexpected opcode 0x%02x for a result", f.opcode)
	}
	r := reader{b: f.body}
	res := &result{kind: r.int(), warnings: f.warnings, traceID: f.traceID}
	switch res.kind {
	case resultRows:
		res.meta = r.readMetadata(false)
		n := r.int()
		// Every value is at least its 4-byte length, so a count the body
		// cannot hold is false; with no columns, a row is nothing at all and
		// a count would spin a reader through that many empty rows.
		if n < 0 || (n > 0 && (len(res.meta.columns) == 0 || int(n) > len(r.b)/(4*len(res.meta.columns)))) {
			return nil, errMalformed
		}
		res.rows = int(n)
	case resultSetKeyspace:
		res.keyspace = r.string()
	}
	if r.err != nil {
		return nil, r.err
	}
	res.body = r
	return res, nil
}

// next reads the next row's raw values.
func (res *result) next() bool {
	if res.rows <= 0 || res.err != nil {
		res.row = nil
		return false
	}
	res.rows--
	if res.row == nil || len(res.row) != len(res.meta.columns) {
		res.row = make([][]byte, len(res.meta.columns))
	}
	for i := range res.row {
		res.row[i] = res.body.bytes()
	}
	if res.body.err != nil {
		res.err = res.body.err
		res.row = nil
		return false
	}
	return true
}

// execute sends a statement to the best host, falling over to the next on
// a connection's failure, and re-preparing a statement a node forgot.
func (s *Session) execute(ctx context.Context, cql string, args []any, o *queryOptions) (*result, error) {
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	idempotent := o.idempotent || isRead(cql)
	rt := s.routeFor(cql, args)
	routed := rt != nil
	var lastErr error
	tried := 0
	for {
		var hosts []target
		if o.host != "" {
			s.mu.RLock()
			h := s.hosts[o.host]
			s.mu.RUnlock()
			if h == nil {
				return nil, fmt.Errorf("cassandra: no host %s", o.host)
			}
			hosts = []target{{h: h, shard: -1}}
		} else {
			hosts = s.candidates(rt)
		}
		if tried >= len(hosts) {
			if lastErr == nil {
				lastErr = ErrNoHosts
			}
			return nil, lastErr
		}
		h := hosts[tried].h
		c, err := s.conn(ctx, hosts[tried])
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			tried++
			if o.host != "" {
				return nil, err
			}
			continue
		}
		start := time.Now()
		res, learnt, err := s.executeOn(ctx, c, cql, args, o, rt)
		if s.config.Tracer != nil {
			s.config.Tracer.TraceQuery(c.addr, cql, time.Since(start), err)
		}
		if learnt != nil && !routed {
			// The first try learned the statement's partition: send any
			// retry to its replicas.
			rt, routed = learnt, true
		}
		if err == nil {
			if res.kind == resultSetKeyspace {
				s.mu.Lock()
				s.keyspace = res.keyspace
				s.mu.Unlock()
			}
			return res, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var ce *connError
		var se *Error
		switch {
		case errors.As(err, &ce):
			h.markDown()
			if ce.written && !idempotent {
				return nil, err
			}
		case errors.As(err, &se) && (se.Code == ErrCodeOverloaded || se.Code == ErrCodeBootstrapping):
			// The node did not run it.
		default:
			return nil, err
		}
		lastErr = err
		tried++
		if o.host != "" {
			return nil, err
		}
	}
}

// isRead reports whether a statement only reads, so may run again.
func isRead(cql string) bool {
	cql = strings.TrimLeft(cql, " \t\r\n(")
	return len(cql) >= 6 && strings.EqualFold(cql[:6], "select")
}

// executeOn runs the statement on one connection: as QUERY without
// arguments, or prepared with them. It returns the statement's route, and
// learns from the answer where the partition's tablet is.
func (s *Session) executeOn(ctx context.Context, c *conn, cql string, args []any, o *queryOptions, rt *route) (*result, *route, error) {
	keyspace := s.Keyspace()
	if keyspace != "" && c.currentKeyspace() != keyspace {
		if err := c.use(ctx, keyspace); err != nil {
			return nil, nil, err
		}
	}
	if len(args) == 0 {
		var w writer
		w.longString(cql)
		s.appendParams(&w, nil, o)
		f, err := c.roundTripFlags(ctx, o.flags(), opQuery, w.b)
		if err != nil {
			return nil, nil, err
		}
		res, err := parseResult(f)
		return res, nil, err
	}
	for attempt := 0; ; attempt++ {
		p, err := s.prepare(ctx, c, cql)
		if err != nil {
			return nil, nil, err
		}
		values, err := bind(p, args)
		if err != nil {
			return nil, nil, err
		}
		if rt == nil {
			rt = routeOf(p, values)
		}
		var w writer
		w.shortBytes(p.id)
		s.appendParams(&w, values, o)
		f, err := c.roundTripFlags(ctx, o.flags(), opExecute, w.b)
		if c.tablets {
			s.learnTablet(rt, f.payload)
		}
		var se *Error
		if errors.As(err, &se) && se.Code == ErrCodeUnprepared && attempt == 0 {
			c.forget(cql)
			continue
		}
		if err != nil {
			return nil, rt, err
		}
		res, err := parseResult(f)
		if err == nil && res.kind == resultRows && res.meta.noMeta {
			res.meta.columns = p.result.columns
		}
		return res, rt, err
	}
}

// bind encodes the arguments by the prepared statement's marker types.
func bind(p *prepared, args []any) ([][]byte, error) {
	cols := p.params.columns
	if len(args) != len(cols) {
		return nil, fmt.Errorf("cassandra: %d arguments for %d markers", len(args), len(cols))
	}
	values := make([][]byte, len(args))
	for i, a := range args {
		v, err := encode(&cols[i].Type, a)
		if err != nil {
			return nil, fmt.Errorf("cassandra: argument %d (%s): %w", i+1, cols[i].Name, err)
		}
		values[i] = v
	}
	return values, nil
}

// routingKey is the partition key the statement's arguments name, as the
// partitioner hashes it, or nil if they do not all.
func routingKey(p *prepared, values [][]byte) []byte {
	idx := p.params.pkIndexes
	if len(idx) == 0 {
		return nil
	}
	for _, i := range idx {
		if i >= len(values) || values[i] == nil || isUnset(values[i]) {
			return nil
		}
	}
	if len(idx) == 1 {
		return values[idx[0]]
	}
	var key []byte
	for _, i := range idx {
		key = binary.BigEndian.AppendUint16(key, uint16(len(values[i])))
		key = append(key, values[i]...)
		key = append(key, 0)
	}
	return key
}

// appendParams writes a QUERY's or EXECUTE's parameters.
func (s *Session) appendParams(w *writer, values [][]byte, o *queryOptions) {
	w.short(uint16(o.consistency))
	var flags byte
	if len(values) > 0 {
		flags |= 0x01
	}
	if o.pageSize > 0 {
		flags |= 0x04
	}
	if len(o.pageState) > 0 {
		flags |= 0x08
	}
	if o.serialConsistency != 0 {
		flags |= 0x10
	}
	if o.hasTimestamp {
		flags |= 0x20
	}
	w.byte(flags)
	if len(values) > 0 {
		w.short(uint16(len(values)))
		for _, v := range values {
			if isUnset(v) {
				w.int(-2)
				continue
			}
			w.bytes(v)
		}
	}
	if o.pageSize > 0 {
		w.int(clampInt32(o.pageSize))
	}
	if len(o.pageState) > 0 {
		w.bytes(o.pageState)
	}
	if o.serialConsistency != 0 {
		w.short(uint16(o.serialConsistency))
	}
	if o.hasTimestamp {
		w.long(o.timestamp)
	}
}
