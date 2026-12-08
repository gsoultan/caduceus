// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"fmt"
	"strings"
)

// Batch is an INSERT whose rows are sent in blocks, column by column, as the
// server stores them: the fastest way to load ClickHouse. The connection is
// busy until the batch is sent or aborted, which every Batch must
// eventually be.
type Batch struct {
	c        *Conn
	columns  []Column
	encoders []encoder
	rows     int
	// sent counts the rows sent in blocks so far.
	sent int64
	done bool
	// release, set by a Pool, gives the connection back once the batch is
	// sent or abandoned.
	release func()
}

// PrepareBatch starts an INSERT, such as "INSERT INTO events" or "INSERT
// INTO events (at, name)", and reads the columns the server expects. ctx
// watches the batch until it is sent.
func (c *Conn) PrepareBatch(ctx context.Context, sql string) (*Batch, error) {
	if err := c.enter(ctx); err != nil {
		return nil, err
	}
	b, err := c.prepareBatch(ctx, insertQuery(sql))
	if err != nil {
		if c.open {
			// The server is waiting for data that will not come.
			_ = c.fail(err)
		}
		return nil, err
	}
	return b, nil
}

func (c *Conn) prepareBatch(ctx context.Context, sql string) (*Batch, error) {
	if err := c.sendQueryFor(ctx, sql, nil, true); err != nil {
		return nil, err
	}
	var header block
	for {
		packet, err := c.receive(&header)
		if err != nil {
			if _, ok := err.(*Exception); ok {
				c.leave()
			}
			return nil, err
		}
		if packet == serverData && len(header.columns) > 0 {
			break
		}
		if packet == serverEndOfStream {
			c.leave()
			return nil, fmt.Errorf("clickhouse: %q is not an INSERT that takes data", sql)
		}
	}
	encoders, err := c.encoders(header.columns)
	if err != nil {
		return nil, err
	}
	return &Batch{c: c, columns: header.columns, encoders: encoders}, nil
}

// encoders returns the encoders of columns: the last batch's, buffers
// grown and all, if it had columns of the same types, as a batch repeated
// into one table does.
func (c *Conn) encoders(columns []Column) ([]encoder, error) {
	if len(c.batchTypes) == len(columns) {
		same := true
		for i, col := range columns {
			same = same && c.batchTypes[i] == col.Type
		}
		if same {
			for _, e := range c.batchEncoders {
				e.truncate(0)
			}
			return c.batchEncoders, nil
		}
	}
	encoders := make([]encoder, len(columns))
	types := make([]string, len(columns))
	for i, col := range columns {
		t, err := parseType(col.Type)
		if err != nil {
			return nil, err
		}
		if encoders[i], err = newEncoder(c, t); err != nil {
			return nil, err
		}
		types[i] = col.Type
	}
	c.batchTypes, c.batchEncoders = types, encoders
	return encoders, nil
}

// insertQuery ends an INSERT that names no format or values with VALUES,
// which the native protocol then takes the data of in blocks. Placeholders
// after VALUES, as in "INSERT INTO t VALUES (?, ?)", are dropped: the batch
// takes the rows.
func insertQuery(sql string) string {
	if q, ok := BatchInsert(sql); ok {
		return q
	}
	return strings.TrimRight(strings.TrimSpace(sql), "; \t\n")
}

// BatchInsert reports whether sql is an INSERT a batch can take the rows
// of, one with no rows of its own: "INSERT INTO t", "INSERT INTO t (a, b)",
// or one whose VALUES are only placeholders. It returns the statement as a
// batch sends it, ending with VALUES.
func BatchInsert(sql string) (string, bool) {
	trimmed := strings.TrimRight(strings.TrimSpace(sql), "; \t\n")
	upper := strings.ToUpper(trimmed)
	if !strings.HasPrefix(upper, "INSERT") || strings.Contains(upper, "SELECT") ||
		strings.Contains(upper, " FORMAT ") {
		return "", false
	}
	at := strings.LastIndex(upper, "VALUES")
	if at < 0 {
		return trimmed + " VALUES", true
	}
	rest := strings.Trim(trimmed[at+len("VALUES"):], " \t\n()?,")
	if rest != "" {
		return "", false
	}
	return trimmed[:at+len("VALUES")], true
}

// Columns describes the columns the server expects, in the order Append
// takes them.
func (b *Batch) Columns() []Column { return b.columns }

// Rows is how many rows are appended and not yet flushed.
func (b *Batch) Rows() int { return b.rows }

// Append adds a row, one value for each column. On an error, nothing of the
// row is kept.
func (b *Batch) Append(values ...any) error {
	if b.done {
		return ErrBatchDone
	}
	if len(values) != len(b.encoders) {
		return fmt.Errorf("clickhouse: Append got %d values for %d columns", len(values), len(b.encoders))
	}
	for i, v := range values {
		if err := b.encoders[i].append(v); err != nil {
			for _, e := range b.encoders[:i+1] {
				e.truncate(b.rows)
			}
			return fmt.Errorf("clickhouse: column %d (%s): %w", i, b.columns[i].Name, err)
		}
	}
	b.rows++
	return nil
}

// Flush sends the rows appended so far as a block, and keeps the batch open
// for more. The server inserts nothing until Send.
func (b *Batch) Flush() error {
	if b.done {
		return ErrBatchDone
	}
	if b.rows == 0 {
		return nil
	}
	c := b.c
	c.wbuf = b.appendBlock(c.wbuf[:0])
	return b.check(c.send())
}

// Send sends what is left of the rows and ends the INSERT, which the server
// then commits; the error is the server's if it refused. The batch is done
// either way.
func (b *Batch) Send() (Result, error) {
	if b.done {
		return Result{}, ErrBatchDone
	}
	c := b.c
	b.done = true
	defer b.finish()
	w := c.wbuf[:0]
	if b.rows > 0 {
		w = b.appendBlock(w)
	}
	c.wbuf = c.appendEmptyBlock(w)
	if err := c.send(); err != nil {
		return Result{}, err
	}
	defer c.leave()
	if err := c.drain(&c.aside); err != nil {
		return Result{}, err
	}
	return Result{progress: c.progress, sent: b.sent}, nil
}

// Abort abandons the batch, nothing of which the server inserts. The
// protocol cannot take back an INSERT once begun, so the connection is
// closed. It is idempotent.
func (b *Batch) Abort() error {
	if b.done {
		return nil
	}
	b.done = true
	_ = b.c.fail(ErrBatchDone)
	b.finish()
	return nil
}

func (b *Batch) check(err error) error {
	if err != nil {
		b.done = true
		b.finish()
	}
	return err
}

// appendBlock appends the rows as a Data packet, and empties the batch.
func (b *Batch) appendBlock(w []byte) []byte {
	c := b.c
	w = appendUvarint(w, clientData)
	w = appendString(w, "")
	from := len(w)
	w = appendBlockInfo(w)
	w = appendUvarint(w, uint64(len(b.encoders)))
	w = appendUvarint(w, uint64(b.rows))
	for i, e := range b.encoders {
		w = appendString(w, b.columns[i].Name)
		if wt, ok := e.(wireTyper); ok {
			w = appendString(w, wt.wireType())
		} else {
			w = appendString(w, b.columns[i].Type)
		}
		if c.revision >= revCustomSerialization {
			w = append(w, 0)
		}
		w = e.data(e.prefix(w))
		e.truncate(0)
	}
	b.sent += int64(b.rows)
	b.rows = 0
	if c.compress {
		w = c.compressFrom(w, from)
	}
	return w
}

// finish gives the connection back to the pool the batch came from, once.
func (b *Batch) finish() {
	if f := b.release; f != nil {
		b.release = nil
		f()
	}
}
