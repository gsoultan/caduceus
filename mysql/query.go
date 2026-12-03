// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"errors"
)

// resultHeader is the start of a result: its columns, or for a statement
// without rows, the OK that is all of it.
type resultHeader struct {
	columns []Column
	raw     [][]byte
	done    bool
	more    bool
	result  okPacket
}

// maxColumns bounds the columns a result may claim, and so what a hostile
// server can make the driver allocate for their descriptions. MySQL refuses
// more than 4096 in a table and MariaDB as many; a result is held to 65535.
const maxColumns = 1<<16 - 1

// readResult reads the start of a result. known and raw, if given, are the
// columns the statement had last time; see readColumns.
func (c *Conn) readResult(known ...*statement) (resultHeader, error) {
	p, err := c.readPacket()
	if err != nil {
		return resultHeader{}, err
	}
	switch firstByte(p) {
	case headerOK:
		ok, valid := parseOK(p)
		if !valid {
			return resultHeader{}, c.fail(ErrMalformed)
		}
		c.status = ok.status
		return resultHeader{done: true, result: ok, more: ok.status&statusMoreResultsExist != 0}, nil
	case headerErr:
		return resultHeader{}, parseError(p)
	case headerLocalInfile:
		return resultHeader{}, c.refuseInfile()
	}
	n, _, size := readLenenc(p)
	if size == 0 || size != len(p) || n > maxColumns {
		return resultHeader{}, c.fail(ErrMalformed)
	}
	var h resultHeader
	if len(known) > 0 && known[0] != nil {
		h.columns, h.raw, err = c.readColumns(int(n), known[0].columns, known[0].raw)
	} else {
		h.columns, h.raw, err = c.readColumns(int(n), nil, nil)
	}
	return h, err
}

// refuseInfile answers a LOAD DATA LOCAL request with no file, and reads the
// server's reply to that.
func (c *Conn) refuseInfile() error {
	if err := c.writePacket(c.wbuf[:4]); err != nil {
		return err
	}
	p, err := c.readPacket()
	if err != nil {
		return err
	}
	if ok, valid := parseOK(p); firstByte(p) == headerOK && valid {
		c.status = ok.status
	}
	return ErrLocalInfile
}

// enter starts an exchange.
func (c *Conn) enter(ctx context.Context) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if c.open {
		return ErrConnBusy
	}
	return c.watcher.start(ctx, c.netConn)
}

// leave ends an exchange that leaves no result open.
func (c *Conn) leave() { c.watcher.finish(c.netConn) }

// Exec runs a statement and returns what it reported. Without arguments it
// goes over the text protocol; with them it is prepared, once per connection,
// and run with them bound. Rows it returns are read and dropped.
func (c *Conn) Exec(ctx context.Context, sql string, args ...any) (Result, error) {
	t := c.config.Tracer
	if t == nil {
		return c.run(ctx, sql, args)
	}
	ctx = t.TraceQueryStart(ctx, c, traceStart(sql, args))
	result, err := c.run(ctx, sql, args)
	t.TraceQueryEnd(ctx, c, TraceQueryEndData{RowsAffected: result.RowsAffected, Err: err})
	return result, err
}

// run is Exec without its tracer.
func (c *Conn) run(ctx context.Context, sql string, args []any) (Result, error) {
	if err := c.enter(ctx); err != nil {
		return Result{}, err
	}
	defer c.leave()
	result, err := c.exec(sql, args)
	if c.retry {
		c.retry = false
		result, err = c.exec(sql, args)
	}
	return result, err
}

func (c *Conn) exec(sql string, args []any) (Result, error) {
	s, err := c.start(sql, args)
	if err != nil {
		return Result{}, err
	}
	return c.drain(s)
}

// start sends a statement, and for one with arguments prepares it first if
// the connection does not have it. It returns the statement prepared, if any.
func (c *Conn) start(sql string, args []any) (*statement, error) {
	if len(args) == 0 {
		return nil, c.send(append(c.command(comQuery), sql...))
	}
	s, err := c.statement(sql)
	if err != nil {
		return nil, err
	}
	if err := c.execute(s, args); err != nil {
		c.discard(s, err)
		return nil, err
	}

	return s, nil
}

// statement returns the prepared statement for sql, preparing it if need be.
func (c *Conn) statement(sql string) (*statement, error) {
	if c.cache != nil {
		if s := c.cache.get(sql); s != nil {
			return s, nil
		}
	}
	s, err := c.prepare(sql)
	if err != nil {
		return nil, err
	}
	if c.cache != nil {
		if evicted := c.cache.put(s); evicted != nil {
			c.queueClose(evicted.id)
		}
	}
	return s, nil
}

// discard drops a statement that failed, if no cache keeps it, and from the
// cache if the server no longer has it. It reports whether the failure was
// that, which running the statement again, prepared afresh, cures.
func (c *Conn) discard(s *statement, err error) (retry bool) {
	if s == nil || c.closed.Load() {
		return false
	}
	if c.cache == nil {
		c.queueClose(s.id)
		return false
	}
	var serverErr *Error
	if errors.As(err, &serverErr) && serverErr.Code == ErrCodeUnknownStatement {
		c.cache.remove(s)
		return true
	}
	return false
}

// drain reads every result of a statement, dropping rows.
func (c *Conn) drain(s *statement) (Result, error) {
	// A statement prepared for this run alone is closed however the run
	// ends: one left open on an error, as rows that fail halfway, counts
	// against the server's max_prepared_stmt_count for every session.
	if c.cache == nil && s != nil {
		defer c.queueClose(s.id)
	}
	var total okPacket
	for {
		h, err := c.readResult(s)
		if err != nil {
			c.retry = c.discard(s, err) && total == (okPacket{})
			return Result{}, err
		}
		if !h.done {
			if h.result, err = c.skipRows(); err != nil {
				return Result{}, err
			}
			h.more = h.result.status&statusMoreResultsExist != 0
		}
		total.affectedRows += h.result.affectedRows
		total.lastInsertID = h.result.lastInsertID
		total.warnings += h.result.warnings
		if !h.more {
			break
		}
		s = nil
	}
	return total.public(), nil
}

// skipRows reads rows up to the end of the result.
func (c *Conn) skipRows() (okPacket, error) {
	for {
		p, err := c.readPacket()
		if err != nil {
			return okPacket{}, err
		}
		switch {
		case isEOF(p):
			return c.endOf(p)
		case firstByte(p) == headerErr:
			return okPacket{}, parseError(p)
		}
	}
}

func (c *Conn) endOf(p []byte) (okPacket, error) {
	ok := parseEOF(p)
	if c.caps&clientDeprecateEOF != 0 {
		var valid bool
		if ok, valid = parseOK(p); !valid {
			return ok, c.fail(ErrMalformed)
		}
	}
	c.status = ok.status
	return ok, nil
}

// Query runs a query and returns its rows, read off the connection as they are
// iterated. Arguments are handled as for Exec.
func (c *Conn) Query(ctx context.Context, sql string, args ...any) (*Rows, error) {
	rows := new(Rows)
	if err := c.tracedQuery(ctx, rows, sql, args); err != nil {
		return nil, err
	}
	return rows, nil
}

// QueryRow runs a query expected to return at most one row. Its error, if any,
// is reported by the row's Scan.
func (c *Conn) QueryRow(ctx context.Context, sql string, args ...any) *Row {
	row := new(Row)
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
	if err != nil || !c.open {
		t.TraceQueryEnd(ctx, c, TraceQueryEndData{Err: err})
		return err
	}
	r.traced = func(err error) { t.TraceQueryEnd(ctx, c, TraceQueryEndData{Err: err}) }
	return nil
}

// issue sends a query and reads the start of its result.
func (c *Conn) issue(sql string, args []any) (*statement, resultHeader, error) {
	s, err := c.start(sql, args)
	if err != nil {
		return nil, resultHeader{}, err
	}
	h, err := c.readResult(s)
	if err != nil {
		c.retry = c.discard(s, err)
		return nil, resultHeader{}, err
	}
	return s, h, nil
}

func (c *Conn) query(ctx context.Context, rows *Rows, sql string, args []any) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	s, h, err := c.issue(sql, args)
	if err != nil && c.retry {
		c.retry = false
		s, h, err = c.issue(sql, args)
	}
	if err != nil {
		c.leave()
		return err
	}
	if s != nil && h.columns != nil && c.cache != nil {
		s.columns, s.raw = h.columns, h.raw
	}
	*rows = Rows{c: c, columns: h.columns, binary: s != nil, done: h.done, more: h.more, result: h.result}
	if c.cache == nil && s != nil {
		rows.stmt = s
	}
	rows.values = rows.inline[:0]
	if len(h.columns) <= len(rows.inline) {
		rows.values = rows.inline[:len(h.columns)]
	} else {
		rows.values = make([][]byte, len(h.columns))
	}
	c.open = true
	if h.done && !h.more {
		rows.release()
	}
	return nil
}
