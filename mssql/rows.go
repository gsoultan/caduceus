// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import "encoding/binary"

// Rows is a result being read off the connection. The connection is busy
// until the rows are read to the end or closed, which Close does, and which
// every Rows must eventually be.
type Rows struct {
	c       *Conn
	columns []Column
	// values are the current row's values, slices of the read buffer or of
	// arena that the next row overwrites; nil is NULL.
	values [][]byte
	spans  []span
	// arena holds the values of the row sent in chunks, the (max) types.
	arena []byte
	nulls []byte
	// scratch holds text converted for a sql.RawBytes.
	scratch []byte
	err     error
	done    bool
	// affected is the rows the reply's statements changed, once it ended.
	affected int64
	// following are the columns of the next result, read when the current
	// one ended.
	following []Column
	more      bool

	inline      [8][]byte
	inlineSpans [8]span

	// traced, if set, tells the tracer the query ended, and then release
	// gives the connection back to its pool; each runs once, when the
	// result ends or is closed.
	traced  func(err error)
	release func()
}

// finish runs what waits on the end of the result: the tracer's end, then
// the pool's release.
func (r *Rows) finish() {
	// Deferred, so that a tracer that panics does not keep a pool's
	// connection, and its slot, for good.
	if f := r.release; f != nil {
		r.release = nil
		defer f()
	}
	if t := r.traced; t != nil {
		r.traced = nil
		t(r.err)
	}
}

// empty is a value of no bytes, which is not NULL.
var empty [0]byte

// begin reads the first result's columns.
func (r *Rows) begin(s *statement) error {
	columns, err := r.c.readColumns(s)
	if err != nil {
		r.stop(err)
		return err
	}
	r.setColumns(columns)
	return nil
}

func (r *Rows) setColumns(columns []Column) {
	r.columns = columns
	if n := len(columns); n <= len(r.inline) {
		r.values, r.spans = r.inline[:n], r.inlineSpans[:n]
	} else {
		r.values, r.spans = make([][]byte, n), make([]span, n)
	}
}

// Columns describes the result's columns. The slice is shared: do not
// change it.
func (r *Rows) Columns() []Column { return r.columns }

// Err is the error, if any, that ended the result: a failure of the
// connection, or the errors the server reported while the rows came.
func (r *Rows) Err() error { return r.err }

// Next reads the next row, reporting false at the end of the result or on an
// error, which Err then returns.
func (r *Rows) Next() bool {
	if r.done {
		return false
	}
	c := r.c
	t, err := c.advance()
	if err != nil {
		r.stop(err)
		return false
	}
	switch t {
	case tokenRow, tokenNBCRow:
		if err := r.parse(t == tokenNBCRow); err != nil {
			r.stop(err)
			return false
		}
		return true
	case tokenColMetadata:
		columns, err := c.readColumns(nil)
		if err != nil {
			r.stop(err)
			return false
		}
		r.following, r.more, r.done = columns, true, true
		return false
	}
	r.end()
	return false
}

// parse reads a ROW, or an NBCROW, whose NULLs are a bitmap up front.
func (r *Rows) parse(nbc bool) error {
	c := r.c
	r.arena, r.scratch = r.arena[:0], r.scratch[:0]
	if r.parseInPlace(nbc) {
		return nil
	}
	var nulls []byte
	if nbc {
		b, err := c.next((len(r.columns) + 7) / 8)
		if err != nil {
			return err
		}
		r.nulls = append(r.nulls[:0], b...)
		nulls = r.nulls
	}
	for i := range r.columns {
		if nulls != nil && nulls[i>>3]&(1<<(i&7)) != 0 {
			r.spans[i] = span{}
			continue
		}
		s, err := c.readValue(&r.columns[i], &r.arena)
		if err != nil {
			return err
		}
		r.spans[i] = s
	}
	// The buffer may have moved while the row was read: take the values
	// only now.
	for i, s := range r.spans {
		switch s.where {
		case inNull:
			r.values[i] = nil
		case inBuf:
			from, to := c.mark+int(s.off), c.mark+int(s.end)
			r.values[i] = c.buf[from:to:to]
		default:
			v := r.arena[s.off:s.end:s.end]
			if v == nil {
				v = empty[:]
			}
			r.values[i] = v
		}
	}
	return nil
}

// parseInPlace reads a row that is whole in the read buffer, its values
// sliced straight out of it, in one pass and with no packet to read, which is
// most rows. It reports false, having taken nothing, for a row that runs past
// what has arrived, has a value sent in chunks or with a text pointer, or has
// one too large; parse then reads it the long way, which also reports what
// was wrong with it.
func (r *Rows) parseInPlace(nbc bool) bool {
	c := r.c
	buf := c.buf[:c.w]
	p := c.r
	var nulls []byte
	if nbc {
		n := (len(r.columns) + 7) / 8
		if len(buf)-p < n {
			return false
		}
		nulls = buf[p : p+n]
		p += n
	}
	values := r.values[:len(r.columns)]
	for i := range r.columns {
		if nulls != nil && nulls[i>>3]&(1<<(i&7)) != 0 {
			values[i] = nil
			continue
		}
		col := &r.columns[i]
		if col.plp || col.text {
			return false
		}
		var n int
		switch col.Type {
		case typeNull:
			values[i] = nil
			continue
		case typeInt1, typeBit, typeInt2, typeInt4, typeInt8, typeFlt4, typeFlt8,
			typeMoney, typeMoney4, typeDateTime, typeDateTim4:
			n = col.Size
		case typeBigVarBinary, typeBigBinary, typeBigVarChar, typeBigChar, typeNVarChar, typeNChar:
			if len(buf)-p < 2 {
				return false
			}
			n = int(buf[p]) | int(buf[p+1])<<8
			p += 2
			if n == 0xffff {
				values[i] = nil
				continue
			}
		case typeVariant:
			if len(buf)-p < 4 {
				return false
			}
			n = int(binary.LittleEndian.Uint32(buf[p:]))
			p += 4
			if n == 0 {
				values[i] = nil
				continue
			}
		default:
			if len(buf)-p < 1 {
				return false
			}
			n = int(buf[p])
			p++
			if n == 0 {
				values[i] = nil
				continue
			}
		}
		if n > c.maxValue || n > len(buf)-p {
			return false
		}
		values[i] = buf[p : p+n : p+n]
		p += n
	}
	c.r = p
	return true
}

// end notes the end of the reply.
func (r *Rows) end() {
	r.done = true
	r.affected = r.c.affected
	r.err = r.c.replyErr()
	r.leave()
	r.finish()
}

// stop ends the result, and every result after it, on an error.
func (r *Rows) stop(err error) {
	r.err = err
	r.done = true
	r.more = false
	r.leave()
	r.finish()
}

func (r *Rows) leave() {
	c := r.c
	if !c.open {
		return
	}
	c.open = false
	c.leave()
}

// NextResultSet moves to the next result of a batch that returns several,
// reporting false when there are no more. The rows of the current one are
// skipped.
func (r *Rows) NextResultSet() bool {
	for !r.done {
		r.Next()
	}
	if !r.more {
		return false
	}
	r.more, r.done = false, false
	r.setColumns(r.following)
	r.following = nil
	return true
}

// Close skips what is left of the result, and of every result after it, so
// that the connection can be used again. It is idempotent, and returns the
// error that ended the result, if any.
func (r *Rows) Close() error {
	if r.c == nil {
		return nil
	}
	for r.NextResultSet() {
	}
	r.finish()
	return r.err
}

// RowsAffected is the rows the statements of the batch changed: inserted,
// updated, deleted or merged, summed over every statement that reports a
// count. Rows a SELECT returns are not counted. It is known once the result,
// and every result after it, has been read to the end or closed; before
// that, and after an error that cut the reply short, it is zero.
func (r *Rows) RowsAffected() int64 {
	if !r.done || r.more {
		return 0
	}
	return r.affected
}

// RawValues returns the current row's values as the server sent them; nil is
// NULL. They are valid until the next call to Next.
func (r *Rows) RawValues() [][]byte { return r.values }
