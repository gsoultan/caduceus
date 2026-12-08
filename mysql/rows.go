// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

// Rows is a result being read off the connection. The connection is busy
// until the rows are read to the end or closed, which Close does, and which
// every Rows must eventually be.
type Rows struct {
	c       *Conn
	columns []Column
	binary  bool
	// values are the current row's values, slices of the read buffer that
	// the next read overwrites; nil is NULL.
	values [][]byte
	err    error
	done   bool
	more   bool
	result okPacket
	// stmt is a statement prepared for this result alone, closed with it.
	stmt *statement
	// inline holds the values of a narrow result, saving an allocation.
	inline [8][]byte

	// traced, if set, tells the tracer the query ended, and then giveBack
	// returns the connection to its pool; each runs once, when the last
	// result ends or the rows are closed.
	traced   func(err error)
	giveBack func()
}

// finish runs what waits on the end of the rows: the tracer's end, then the
// pool's release.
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

// Columns describes the result's columns. The slice is the Rows' own.
func (r *Rows) Columns() []Column { return r.columns }

// Err is the error, if any, that ended the result early.
func (r *Rows) Err() error { return r.err }

// Result is what the server reported at the end of the result: rows affected,
// last insert id and warnings. It is known once Next has returned false.
func (r *Rows) Result() Result { return r.result.public() }

// Next reads the next row, reporting false at the end of the result or on an
// error, which Err then returns.
func (r *Rows) Next() bool {
	if r.done {
		return false
	}
	p, err := r.c.readPacket()
	if err != nil {
		r.stop(err)
		return false
	}
	switch {
	case isEOF(p):
		r.end(p)
		return false
	case firstByte(p) == headerErr:
		r.stop(parseError(p))
		return false
	}
	if !r.parse(p) {
		r.stop(r.c.fail(ErrMalformed))
		return false
	}
	return true
}

func (r *Rows) parse(p []byte) bool {
	if r.binary {
		return r.parseBinary(p)
	}
	return r.parseText(p)
}

func (r *Rows) parseText(p []byte) bool {
	for i := range r.values {
		s, _, n, ok := readLenencString(p)
		if !ok {
			return false
		}
		r.values[i] = s
		p = p[n:]
	}
	return true
}

func (r *Rows) parseBinary(p []byte) bool {
	nullBytes := (len(r.columns) + 7 + 2) / 8
	if len(p) < 1+nullBytes || p[0] != headerOK {
		return false
	}
	nulls := p[1 : 1+nullBytes]
	off := 1 + nullBytes
	values := r.values
	columns := r.columns[:len(values)]
	for i := range values {
		bit := uint(i) + 2
		if nulls[bit>>3]&(1<<(bit&7)) != 0 {
			values[i] = nil
			continue
		}
		typ := columns[i].Type
		if size := int(binaryFixedSize[typ]); size != 0 {
			if len(p)-off < size {
				return false
			}
			values[i] = p[off : off+size : off+size]
			off += size
			continue
		}
		v, n, ok := binaryValue(typ, p[off:])
		if !ok {
			return false
		}
		values[i] = v
		off += n
	}
	return true
}

// binaryFixedSize is the size of a value of each type the binary protocol
// sends at a fixed size, and zero for the others; binaryValue has the same.
var binaryFixedSize = [256]uint8{
	typeTiny: 1, typeShort: 2, typeYear: 2, typeLong: 4, typeInt24: 4, typeFloat: 4,
	typeLongLong: 8, typeDouble: 8,
}

// binaryValue splits one value of the binary protocol off the front of p.
func binaryValue(typ byte, p []byte) ([]byte, int, bool) {
	size := 0
	switch typ {
	case typeTiny:
		size = 1
	case typeShort, typeYear:
		size = 2
	case typeLong, typeInt24, typeFloat:
		size = 4
	case typeLongLong, typeDouble:
		size = 8
	case typeDate, typeDateTime, typeTimestamp, typeTime:
		if len(p) == 0 || len(p) < 1+int(p[0]) {
			return nil, 0, false
		}
		end := 1 + int(p[0])
		return p[1:end:end], end, true
	default:
		s, _, n, ok := readLenencString(p)
		return s, n, ok
	}
	if len(p) < size {
		return nil, 0, false
	}
	return p[:size:size], size, true
}

// end reads the packet that ends a result.
func (r *Rows) end(p []byte) {
	ok := parseEOF(p)
	if r.c.caps&clientDeprecateEOF != 0 {
		var valid bool
		if ok, valid = parseOK(p); !valid {
			r.stop(r.c.fail(ErrMalformed))
			return
		}
	}
	r.result = ok
	r.c.status = ok.status
	r.done = true
	r.more = ok.status&statusMoreResultsExist != 0
	if !r.more {
		r.release()
		r.finish()
	}
}

// stop ends the result, and every result after it, on an error.
func (r *Rows) stop(err error) {
	r.err = err
	r.done = true
	r.more = false
	r.release()
	r.finish()
}

func (r *Rows) release() {
	c := r.c
	if !c.open {
		return
	}
	c.open = false
	if r.stmt != nil && !c.closed.Load() {
		c.queueClose(r.stmt.id)
		r.stmt = nil
	}
	c.watcher.finish(c.netConn)
}

// NextResultSet moves to the next result of a statement that returns several,
// such as a CALL, reporting false when there are no more. The rows of the
// current one are skipped.
func (r *Rows) NextResultSet() bool {
	for !r.done {
		r.Next()
	}
	if !r.more {
		return false
	}
	r.more = false
	next, err := r.c.readResult()
	if err != nil {
		r.stop(err)
		return false
	}
	r.columns, r.done, r.result, r.more = next.columns, next.done, next.result, next.more
	r.values = make([][]byte, len(r.columns))
	if r.done && !r.more {
		r.release()
		r.finish()
	}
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

// Values returns the current row's values in the binary protocol's natural Go
// types, as Scan into *any would; see Scan.
func (r *Rows) Values() ([]any, error) {
	values := make([]any, len(r.values))
	for i := range values {
		if err := r.scanColumn(i, &values[i]); err != nil {
			return nil, err
		}
	}
	return values, nil
}

// RawValues returns the current row's values as the server sent them: text for
// a statement without arguments, the binary protocol's encoding for one with
// them; nil is NULL. They are valid until the next call to Next.
func (r *Rows) RawValues() [][]byte { return r.values }

// Binary reports whether the rows are in the binary protocol, as the rows of a
// statement with arguments are.
func (r *Rows) Binary() bool { return r.binary }
