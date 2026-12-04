// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import "fmt"

// Rows is a result being read off the connection, a block at a time. The
// connection is busy until the rows are read to the end or closed, which
// Close does, and which every Rows must eventually be.
type Rows struct {
	c   *Conn
	b   *block
	row int
	err error
	// done is set when the result has ended; begun once its columns are
	// known.
	done bool

	// traced, if set, tells the tracer the query ended, and then giveBack
	// returns the connection to its pool; each runs once, when the result
	// ends.
	traced   func(err error)
	giveBack func()
}

// finish runs what waits on the end of the result: the tracer's end, then
// the pool's release.
func (r *Rows) finish() {
	// Deferred, so that a tracer that panics does not keep a pool's
	// connection, and its slot, for good.
	if f := r.giveBack; f != nil {
		r.giveBack = nil
		defer f()
	}
	if t := r.traced; t != nil {
		r.traced = nil
		t(r.err)
	}
}

// begin reads the result's header, the block of no rows that names its
// columns. A statement without a result has none, and ends at once.
func (r *Rows) begin() error {
	c := r.c
	packet, err := c.receive(r.b)
	if err != nil {
		r.stop(err)
		return err
	}
	switch packet {
	case serverData:
		r.row = r.b.rows - 1
		if r.b.rows > 0 {
			// No header: this block is the first of the rows.
			r.row = -1
		}
		return nil
	case serverEndOfStream:
		r.b.columns, r.b.rows = nil, 0
		r.end()
		return nil
	}
	err = c.fail(fmt.Errorf("clickhouse: unexpected packet %d: %w", packet, ErrMalformed))
	r.stop(err)
	return err
}

// Columns describes the result's columns. The slice is shared: do not
// change it, and do not keep it past the next query.
func (r *Rows) Columns() []Column { return r.b.columns }

// Err is the error, if any, that ended the result.
func (r *Rows) Err() error { return r.err }

// Next moves to the next row, reporting false at the end of the result or on
// an error, which Err then returns.
func (r *Rows) Next() bool {
	if r.done {
		return false
	}
	r.row++
	if r.row < r.b.rows {
		return true
	}
	for {
		packet, err := r.c.receive(r.b)
		if err != nil {
			r.stop(err)
			return false
		}
		switch packet {
		case serverData:
			if r.b.rows > 0 {
				r.row = 0
				return true
			}
		case serverEndOfStream:
			r.end()
			return false
		default:
			r.stop(r.c.fail(fmt.Errorf("clickhouse: unexpected packet %d: %w", packet, ErrMalformed)))
			return false
		}
	}
}

// Scan reads the current row into dest, one destination for each column.
//
// A destination is a pointer to a type the column's values convert to: the
// integer and float types, string, []byte, sql.RawBytes, bool, time.Time,
// time.Duration, *big.Int, netip.Addr, [16]byte for a UUID, a slice for an
// Array, a map for a Map, a []any or a struct for a Tuple; a sql.Scanner;
// any, which takes the column's natural type; or a pointer to any of those
// pointers, which NULL sets to nil. A nil destination skips its column.
//
// Strings and []byte are copies; sql.RawBytes aliases the block and is
// valid until the next call to Next.
func (r *Rows) Scan(dest ...any) error {
	if len(dest) != len(r.b.columns) {
		return fmt.Errorf("clickhouse: Scan got %d destinations for %d columns", len(dest), len(r.b.columns))
	}
	if r.row < 0 || r.row >= r.b.rows {
		return fmt.Errorf("clickhouse: Scan called without a row; call Next first")
	}
	for i, d := range dest {
		if err := scanInto(r.b.decoders[i], r.b.data, r.row, d); err != nil {
			return fmt.Errorf("clickhouse: scanning column %d (%s): %w", i, r.b.columns[i].Name, err)
		}
	}
	return nil
}

// ScanColumn reads column i of the current row into dest, as Scan does.
func (r *Rows) ScanColumn(i int, dest any) error {
	if i < 0 || i >= len(r.b.columns) || r.row < 0 || r.row >= r.b.rows {
		return fmt.Errorf("clickhouse: no column %d of a current row", i)
	}
	if err := scanInto(r.b.decoders[i], r.b.data, r.row, dest); err != nil {
		return fmt.Errorf("clickhouse: scanning column %d (%s): %w", i, r.b.columns[i].Name, err)
	}
	return nil
}

// Value is column i of the current row as its natural Go type, nil for
// NULL: int8 to uint64, float32, float64, bool, string, time.Time,
// time.Duration, *big.Int, netip.Addr, a slice, a map or a []any. Outside
// the columns, or without a current row, it is nil.
func (r *Rows) Value(i int) any {
	if i < 0 || i >= len(r.b.decoders) || r.row < 0 || r.row >= r.b.rows {
		return nil
	}
	d := r.b.decoders[i]
	if d.isNull(r.b.data, r.row) {
		return nil
	}
	return d.value(r.b.data, r.row)
}

// Progress is what the server has reported of the query so far.
func (r *Rows) Progress() Progress { return r.c.progress }

// Close skips what is left of the result, a block at a time. A result still
// coming after a few blocks, a large one abandoned, is cancelled: the server
// stops, and ends it at once. It is idempotent.
func (r *Rows) Close() error {
	if r.done {
		return r.err
	}
	r.row = r.b.rows
	for n := 0; r.Next(); n++ {
		r.row = r.b.rows - 1
		if n == closeBlocksBeforeCancel {
			r.c.wbuf = appendUvarint(r.c.wbuf[:0], clientCancel)
			if err := r.c.send(); err != nil {
				r.stop(err)
			}
		}
	}
	return r.err
}

// closeBlocksBeforeCancel is how many blocks Close reads before it cancels
// the query. A small result, QueryRow's above all, has ended by then and
// costs no Cancel; a Cancel the server gets after the end it ignores.
const closeBlocksBeforeCancel = 3

func (r *Rows) end() {
	r.done = true
	r.row = r.b.rows
	r.c.idle()
	r.release()
	r.finish()
}

func (r *Rows) stop(err error) {
	r.err = err
	r.done = true
	r.row = r.b.rows
	r.release()
	r.finish()
}

func (r *Rows) release() {
	if r.c.open {
		r.c.leave()
	}
}
