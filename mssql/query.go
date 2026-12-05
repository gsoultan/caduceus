// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"bytes"
	"context"
	"errors"
)

// enter starts an exchange.
func (c *Conn) enter(ctx context.Context) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if c.open {
		return ErrConnBusy
	}
	if c.aborted {
		return ErrTxAborted
	}
	return c.watcher.start(ctx, c.netConn)
}

// leave ends an exchange that leaves no result open.
func (c *Conn) leave() { c.watcher.finish(c.netConn) }

// Exec runs a statement and returns what it reported; rows it returns are
// read and dropped. Without arguments it goes as a SQL batch, which may hold
// several statements; with them it is prepared, once per connection, and run
// on the handle.
func (c *Conn) Exec(ctx context.Context, sql string, args ...any) (Result, error) {
	t := c.config.Tracer
	if t == nil {
		return c.exec(ctx, sql, args)
	}
	ctx = t.TraceQueryStart(ctx, c, traceStart(sql, args))
	result, err := c.exec(ctx, sql, args)
	t.TraceQueryEnd(ctx, c, TraceQueryEndData{RowsAffected: result.RowsAffected, Err: err})
	return result, err
}

// exec is Exec without its tracer.
func (c *Conn) exec(ctx context.Context, sql string, args []any) (Result, error) {
	if err := c.enter(ctx); err != nil {
		return Result{}, err
	}
	defer c.leave()
	for attempt := 0; ; attempt++ {
		if err := c.request(sql, args); err != nil {
			return Result{}, err
		}
		n, err := c.drain()
		if attempt == 0 && c.stale(err) {
			continue
		}
		return Result{RowsAffected: n}, err
	}
}

// Query runs a query and returns its rows, which must be closed.
func (c *Conn) Query(ctx context.Context, sql string, args ...any) (*Rows, error) {
	r := &Rows{}
	if err := c.tracedQuery(ctx, r, sql, args); err != nil {
		return nil, err
	}
	return r, nil
}

// QueryRow runs a query for its first row; see Row.
func (c *Conn) QueryRow(ctx context.Context, sql string, args ...any) *Row {
	row := &Row{}
	row.err = c.tracedQuery(ctx, &row.rows, sql, args)
	return row
}

// tracedQuery is query told to the tracer: its end now, if no rows are left
// open, or when they end.
func (c *Conn) tracedQuery(ctx context.Context, r *Rows, sql string, args []any) error {
	t := c.config.Tracer
	if t == nil {
		return c.query(ctx, r, sql, args)
	}
	ctx = t.TraceQueryStart(ctx, c, traceStart(sql, args))
	err := c.query(ctx, r, sql, args)
	if err != nil || r.done {
		t.TraceQueryEnd(ctx, c, TraceQueryEndData{Err: err})
		return err
	}
	r.traced = func(err error) { t.TraceQueryEnd(ctx, c, TraceQueryEndData{Err: err}) }
	return nil
}

func (c *Conn) query(ctx context.Context, r *Rows, sql string, args []any) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		if err := c.request(sql, args); err != nil {
			c.leave()
			return err
		}
		t, err := c.advance()
		if err != nil {
			c.leave()
			return err
		}
		r.c = c
		switch t {
		case tokenColMetadata:
			c.open = true
			return r.begin(c.stmt)
		case tokenRow, tokenNBCRow:
			c.leave()
			return c.fail(ErrMalformed)
		}
		err = c.replyErr()
		if attempt == 0 && c.stale(err) {
			continue
		}
		// A statement that returned no rows: Rows with no columns.
		r.done = true
		r.affected = c.affected
		r.err = err
		c.leave()
		return err
	}
}

// request sends a statement.
func (c *Conn) request(sql string, args []any) error {
	c.stmt, c.pending = nil, nil
	if len(args) == 0 {
		if err := c.sendBatch(sql); err != nil {
			return err
		}
		c.beginReply()
		return nil
	}
	if err := c.binder.bind(args, c.location); err != nil {
		return err
	}
	if c.begin != "" {
		if err := c.flushBegin(); err != nil {
			return err
		}
	}
	var err error
	switch s := c.cached(sql); {
	case c.cache == nil:
		err = c.sendExecuteSQL(sql)
	case s != nil:
		c.stmt = s
		err = c.sendExecute(s)
	default:
		c.pending = &statement{sql: sql, decl: string(c.binder.decl)}
		err = c.sendPrepExec(c.pending)
	}
	if err != nil {
		return err
	}
	c.beginReply()
	return nil
}

// cached is the prepared statement for sql, if it was prepared for arguments
// of the types binder holds. One prepared for others is let go.
func (c *Conn) cached(sql string) *statement {
	if c.cache == nil {
		return nil
	}
	s := c.cache.get(sql)
	if s == nil || s.decl == string(c.binder.decl) {
		return s
	}
	c.cache.remove(s)
	c.queueUnprepare(s.handle)
	return nil
}

// prepared keeps the statement sp_prepexec has prepared, with the handle the
// server gave it.
func (c *Conn) prepared(handle uint32) {
	s := c.pending
	c.pending = nil
	s.handle = int32(handle)
	c.stmt = s
	if evicted := c.cache.put(s); evicted != nil {
		c.queueUnprepare(evicted.handle)
	}
}

// stale reports whether err is the server no longer knowing the handle the
// statement ran on, and if so lets the statement go, so that running it again
// prepares it afresh.
func (c *Conn) stale(err error) bool {
	var serverErr *Error
	if c.stmt == nil || c.closed.Load() || !errors.As(err, &serverErr) || serverErr.Number != ErrNumUnknownHandle {
		return false
	}
	c.cache.remove(c.stmt)
	c.stmt = nil
	return true
}

// drain reads the rest of the reply, dropping rows, and returns the rows the
// statements without results changed.
func (c *Conn) drain() (int64, error) {
	var columns []Column
	for {
		t, err := c.advance()
		if err != nil {
			return 0, err
		}
		switch t {
		case tokenColMetadata:
			if columns, err = c.readColumns(nil); err != nil {
				return 0, err
			}
		case tokenRow, tokenNBCRow:
			if columns == nil {
				return 0, c.fail(ErrMalformed)
			}
			if err := c.skipRow(columns, t == tokenNBCRow); err != nil {
				return 0, err
			}
		default:
			return c.affected, c.replyErr()
		}
	}
}

// skipRow reads a row and drops it.
func (c *Conn) skipRow(columns []Column, nbc bool) error {
	var nulls []byte
	if nbc {
		b, err := c.next((len(columns) + 7) / 8)
		if err != nil {
			return err
		}
		nulls = append(c.nulls[:0], b...)
		c.nulls = nulls
	}
	for i := range columns {
		if nulls != nil && nulls[i/8]&(1<<(i%8)) != 0 {
			continue
		}
		c.scratch = c.scratch[:0]
		if _, err := c.readValue(&columns[i], &c.scratch); err != nil {
			return err
		}
	}
	return nil
}

// readColumns reads a COLMETADATA, reusing the columns of s, or of the last
// result, if they are the same byte for byte.
func (c *Conn) readColumns(s *statement) ([]Column, error) {
	known, columns := c.lastRaw, c.lastColumns
	if s != nil && s.raw != nil {
		known, columns = s.raw, s.columns
	}
	if len(known) > 0 {
		b, ok, err := c.peek(len(known))
		if err != nil {
			return nil, err
		}
		if ok && bytes.Equal(b, known) {
			c.r += len(known)
			c.inResult = true
			return columns, nil
		}
	}
	start := c.r - c.mark
	columns, err := c.parseColumns()
	c.inResult = true
	if err != nil {
		return nil, err
	}
	raw := append([]byte(nil), c.buf[c.mark+start:c.r]...)
	if s != nil {
		s.raw, s.columns = raw, columns
	}
	c.lastRaw, c.lastColumns = raw, columns
	return columns, nil
}

// peek returns the next n bytes of the reply without taking them, reading
// packets for them; ok is false when the reply is shorter.
func (c *Conn) peek(n int) (b []byte, ok bool, err error) {
	for c.w-c.r < n {
		if c.eom {
			return nil, false, nil
		}
		if err := c.readPacket(); err != nil {
			return nil, false, err
		}
	}
	return c.buf[c.r : c.r+n], true, nil
}
