// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package thrift is Apache Thrift's binary protocol: a writer that appends
// messages to a buffer, and a reader that decodes them into generic values,
// bounded in size and depth, for clients that speak to Thrift services
// without generated code.
package thrift

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
)

// Field and element types.
const (
	Stop   byte = 0
	Bool   byte = 2
	Byte   byte = 3
	Double byte = 4
	I16    byte = 6
	I32    byte = 8
	I64    byte = 10
	String byte = 11
	Struct byte = 12
	Map    byte = 13
	Set    byte = 14
	List   byte = 15
)

// Message types.
const (
	Call      byte = 1
	Reply     byte = 2
	Exception byte = 3
	Oneway    byte = 4
)

const version1 = 0x80010000

// ErrProtocol is a message that does not decode.
var ErrProtocol = errors.New("thrift: malformed message")

// ErrTooLarge is a message over the reader's limit.
var ErrTooLarge = errors.New("thrift: message too large")

// Writer appends a message to a buffer.
type Writer struct {
	B []byte
}

// MessageBegin writes a strict message header.
func (w *Writer) MessageBegin(name string, typ byte, seq int32) {
	w.I32(int32(uint32(version1) | uint32(typ)))
	w.String(name)
	w.I32(seq)
}

// Field writes a field header.
func (w *Writer) Field(typ byte, id int16) {
	w.B = append(w.B, typ)
	w.I16(id)
}

// FieldStop ends a struct.
func (w *Writer) FieldStop() { w.B = append(w.B, Stop) }

// Bool writes a bool.
func (w *Writer) Bool(v bool) {
	if v {
		w.B = append(w.B, 1)
	} else {
		w.B = append(w.B, 0)
	}
}

// Byte writes a byte.
func (w *Writer) Byte(v int8) { w.B = append(w.B, byte(v)) }

// I16 writes an i16.
func (w *Writer) I16(v int16) { w.B = binary.BigEndian.AppendUint16(w.B, uint16(v)) }

// I32 writes an i32.
func (w *Writer) I32(v int32) { w.B = binary.BigEndian.AppendUint32(w.B, uint32(v)) }

// I64 writes an i64.
func (w *Writer) I64(v int64) { w.B = binary.BigEndian.AppendUint64(w.B, uint64(v)) }

// Double writes a double.
func (w *Writer) Double(v float64) { w.B = binary.BigEndian.AppendUint64(w.B, math.Float64bits(v)) }

// String writes a string.
func (w *Writer) String(v string) {
	w.I32(int32(len(v)))
	w.B = append(w.B, v...)
}

// Binary writes a binary.
func (w *Writer) Binary(v []byte) {
	w.I32(int32(len(v)))
	w.B = append(w.B, v...)
}

// ListBegin writes a list or set header.
func (w *Writer) ListBegin(elem byte, n int) {
	w.B = append(w.B, elem)
	w.I32(int32(n))
}

// MapBegin writes a map header.
func (w *Writer) MapBegin(key, value byte, n int) {
	w.B = append(w.B, key, value)
	w.I32(int32(n))
}

// StringMap writes a map<string, string>.
func (w *Writer) StringMap(m map[string]string) {
	w.MapBegin(String, String, len(m))
	for k, v := range m {
		w.String(k)
		w.String(v)
	}
}

// Fields is a decoded struct, by field id.
type Fields map[int16]any

// Struct is field id's struct, or nil.
func (f Fields) Struct(id int16) Fields {
	s, _ := f[id].(Fields)
	return s
}

// Int is field id's integer of any width, and whether it is one.
func (f Fields) Int(id int16) (int64, bool) {
	switch v := f[id].(type) {
	case int8:
		return int64(v), true
	case int16:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	}
	return 0, false
}

// Bool is field id's bool, false if it is missing.
func (f Fields) Bool(id int16) bool {
	b, _ := f[id].(bool)
	return b
}

// Bytes is field id's string or binary.
func (f Fields) Bytes(id int16) []byte {
	b, _ := f[id].([]byte)
	return b
}

// Str is field id's string, empty if it is missing.
func (f Fields) Str(id int16) string { return string(f.Bytes(id)) }

// Lists of these element types decode to typed slices: []bool, []int8,
// []int16, []int32, []int64, []float64, [][]byte for strings and []Fields
// for structs. Lists of other lists, maps and sets decode to []any.

// MapValue is a decoded map.
type MapValue struct {
	Keys, Values []any
}

// Message is a decoded message's header.
type Message struct {
	Name string
	Type byte
	Seq  int32
}

// AppError is a TApplicationException.
type AppError struct {
	Message string
	Type    int32
}

func (e *AppError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("thrift: application exception %d", e.Type)
	}
	return "thrift: " + e.Message
}

// maxDepth bounds nesting.
const maxDepth = 64

// Reader decodes from a byte stream, at most Max bytes of it.
type Reader struct {
	r     *bufio.Reader
	n     int64
	max   int64
	depth int
}

// NewReader decodes from r, failing with ErrTooLarge past max bytes.
func NewReader(r *bufio.Reader, max int64) *Reader {
	return &Reader{r: r, max: max}
}

// Reset begins a new message: the byte count starts again.
func (r *Reader) Reset() { r.n, r.depth = 0, 0 }

func (r *Reader) take(n int64) error {
	r.n += n
	if r.n > r.max {
		return ErrTooLarge
	}
	return nil
}

func eof(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (r *Reader) byte1() (byte, error) {
	if err := r.take(1); err != nil {
		return 0, err
	}
	b, err := r.r.ReadByte()
	return b, eof(err)
}

func (r *Reader) fixed(n int) ([]byte, error) {
	if err := r.take(int64(n)); err != nil {
		return nil, err
	}
	b, err := r.r.Peek(n)
	if err != nil {
		return nil, eof(err)
	}
	_, _ = r.r.Discard(n)
	return b, nil
}

func (r *Reader) i16() (int16, error) {
	b, err := r.fixed(2)
	if err != nil {
		return 0, err
	}
	return int16(binary.BigEndian.Uint16(b)), nil
}

func (r *Reader) i32() (int32, error) {
	b, err := r.fixed(4)
	if err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(b)), nil
}

func (r *Reader) i64() (int64, error) {
	b, err := r.fixed(8)
	if err != nil {
		return 0, err
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

// size reads a length or count that must be non-negative and leave room
// for at least each element's minimum size.
func (r *Reader) size(each int64) (int, error) {
	n, err := r.i32()
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, fmt.Errorf("%w: negative size", ErrProtocol)
	}
	if int64(n)*each > r.max-r.n {
		return 0, ErrTooLarge
	}
	return int(n), nil
}

func (r *Reader) bytes() ([]byte, error) {
	n, err := r.size(1)
	if err != nil {
		return nil, err
	}
	return r.readN(n)
}

// readN reads n bytes into a new slice, for sizes fixed cannot peek.
func (r *Reader) readN(n int) ([]byte, error) {
	if err := r.take(int64(n)); err != nil {
		return nil, err
	}
	b := make([]byte, n)
	_, err := io.ReadFull(r.r, b)
	return b, eof(err)
}

// MessageBegin reads a message header, strict or not.
func (r *Reader) MessageBegin() (Message, error) {
	v, err := r.i32()
	if err != nil {
		return Message{}, err
	}
	var m Message
	if v < 0 {
		if uint32(v)&0xffff0000 != version1 {
			return m, fmt.Errorf("%w: unknown version %#x", ErrProtocol, uint32(v)&0xffff0000)
		}
		m.Type = byte(v)
		name, err := r.bytes()
		if err != nil {
			return m, err
		}
		m.Name = string(name)
	} else {
		// The old form: the name's length, the name, then the type.
		if int64(v) > r.max-r.n {
			return m, ErrTooLarge
		}
		name, err := r.readN(int(v))
		if err != nil {
			return m, err
		}
		m.Name = string(name)
		if m.Type, err = r.byte1(); err != nil {
			return m, err
		}
	}
	m.Seq, err = r.i32()
	return m, err
}

// Struct reads a struct.
func (r *Reader) Struct() (Fields, error) {
	r.depth++
	defer func() { r.depth-- }()
	if r.depth > maxDepth {
		return nil, fmt.Errorf("%w: nested too deeply", ErrProtocol)
	}
	f := Fields{}
	for {
		typ, err := r.byte1()
		if err != nil {
			return nil, err
		}
		if typ == Stop {
			return f, nil
		}
		id, err := r.i16()
		if err != nil {
			return nil, err
		}
		v, err := r.value(typ)
		if err != nil {
			return nil, err
		}
		f[id] = v
	}
}

// minSize is the fewest bytes a value of the type takes.
func minSize(typ byte) int64 {
	switch typ {
	case Bool, Byte, Struct:
		return 1
	case I16:
		return 2
	case I32, String:
		return 4
	case Double, I64:
		return 8
	case Map:
		return 6
	case List, Set:
		return 5
	}
	return 1
}

func (r *Reader) value(typ byte) (any, error) {
	switch typ {
	case Bool:
		b, err := r.byte1()
		return b != 0, err
	case Byte:
		b, err := r.byte1()
		return int8(b), err
	case I16:
		return r.i16()
	case I32:
		return r.i32()
	case I64:
		return r.i64()
	case Double:
		v, err := r.i64()
		return math.Float64frombits(uint64(v)), err
	case String:
		return r.bytes()
	case Struct:
		return r.Struct()
	case List, Set:
		return r.list()
	case Map:
		return r.mapValue()
	}
	return nil, fmt.Errorf("%w: unknown type %d", ErrProtocol, typ)
}

// capped is how much to allocate up front for n elements: the rest
// grows as they arrive, so a count is never trusted with memory before
// its bytes are.
func capped(n int) int { return min(n, 1024) }

// slabSize is the size of the slabs that short strings of a list share, and
// slabElem the longest string put in one.
const (
	slabSize = 32 << 10
	slabElem = 1 << 10
)

func (r *Reader) list() (any, error) {
	elem, err := r.byte1()
	if err != nil {
		return nil, err
	}
	n, err := r.size(minSize(elem))
	if err != nil {
		return nil, err
	}
	r.depth++
	defer func() { r.depth-- }()
	if r.depth > maxDepth {
		return nil, fmt.Errorf("%w: nested too deeply", ErrProtocol)
	}
	switch elem {
	case Bool:
		out := make([]bool, n)
		b, err := r.readN(n)
		if err != nil {
			return nil, err
		}
		for i, x := range b {
			out[i] = x != 0
		}
		return out, nil
	case Byte:
		out := make([]int8, n)
		b, err := r.readN(n)
		if err != nil {
			return nil, err
		}
		for i, x := range b {
			out[i] = int8(x)
		}
		return out, nil
	case I16:
		out := make([]int16, n)
		for i := range out {
			if out[i], err = r.i16(); err != nil {
				return nil, err
			}
		}
		return out, nil
	case I32:
		out := make([]int32, n)
		for i := range out {
			if out[i], err = r.i32(); err != nil {
				return nil, err
			}
		}
		return out, nil
	case I64:
		out := make([]int64, n)
		for i := range out {
			if out[i], err = r.i64(); err != nil {
				return nil, err
			}
		}
		return out, nil
	case Double:
		out := make([]float64, n)
		for i := range out {
			v, err := r.i64()
			if err != nil {
				return nil, err
			}
			out[i] = math.Float64frombits(uint64(v))
		}
		return out, nil
	case String:
		// Short elements are carved out of shared slabs, so that a column
		// of many strings costs a few allocations rather than one each.
		out := make([][]byte, 0, capped(n))
		var slab []byte
		for i := range n {
			m, err := r.size(1)
			if err != nil {
				return nil, err
			}
			if m > slabElem {
				b, err := r.readN(m)
				if err != nil {
					return nil, err
				}
				out = append(out, b)
				continue
			}
			if err := r.take(int64(m)); err != nil {
				return nil, err
			}
			if cap(slab)-len(slab) < m {
				// Guess that the strings left are about this long.
				slab = make([]byte, 0, max(m, min(slabSize, (n-i)*m)))
			}
			start := len(slab)
			slab = slab[:start+m]
			b := slab[start : start+m : start+m]
			if _, err := io.ReadFull(r.r, b); err != nil {
				return nil, eof(err)
			}
			out = append(out, b)
		}
		return out, nil
	case Struct:
		out := make([]Fields, 0, capped(n))
		for range n {
			s, err := r.Struct()
			if err != nil {
				return nil, err
			}
			out = append(out, s)
		}
		return out, nil
	}
	out := make([]any, 0, capped(n))
	for range n {
		v, err := r.value(elem)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

func (r *Reader) mapValue() (any, error) {
	k, err := r.byte1()
	if err != nil {
		return nil, err
	}
	v, err := r.byte1()
	if err != nil {
		return nil, err
	}
	n, err := r.size(minSize(k) + minSize(v))
	if err != nil {
		return nil, err
	}
	r.depth++
	defer func() { r.depth-- }()
	if r.depth > maxDepth {
		return nil, fmt.Errorf("%w: nested too deeply", ErrProtocol)
	}
	m := MapValue{Keys: make([]any, 0, capped(n)), Values: make([]any, 0, capped(n))}
	for range n {
		kv, err := r.value(k)
		if err != nil {
			return nil, err
		}
		vv, err := r.value(v)
		if err != nil {
			return nil, err
		}
		m.Keys = append(m.Keys, kv)
		m.Values = append(m.Values, vv)
	}
	return m, nil
}

// Reply reads a reply to the call named name with sequence number seq,
// and returns its result struct. An exception reply is an *AppError.
func (r *Reader) Reply(name string, seq int32) (Fields, error) {
	m, err := r.MessageBegin()
	if err != nil {
		return nil, err
	}
	s, err := r.Struct()
	if err != nil {
		return nil, err
	}
	switch {
	case m.Type == Exception:
		return nil, &AppError{Message: s.Str(1), Type: int32(intOr(s, 2))}
	case m.Type != Reply:
		return nil, fmt.Errorf("%w: message type %d, not a reply", ErrProtocol, m.Type)
	case m.Name != name || m.Seq != seq:
		return nil, fmt.Errorf("%w: a reply to %q #%d, not %q #%d", ErrProtocol, m.Name, m.Seq, name, seq)
	}
	return s, nil
}

func intOr(f Fields, id int16) int64 {
	n, _ := f.Int(id)
	return n
}
