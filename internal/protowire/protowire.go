// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package protowire writes and reads the Protocol Buffers wire format, for
// the drivers whose servers speak gRPC: enough of it to encode a request
// field by field and walk a response's fields, without generated code.
package protowire

import (
	"encoding/binary"
	"errors"
	"math"
)

// Wire types.
const (
	Varint  = 0
	Fixed64 = 1
	Bytes   = 2
	Fixed32 = 5
)

// ErrMalformed is input that is not valid protobuf.
var ErrMalformed = errors.New("malformed protobuf")

// Encoder appends fields to Buf.
type Encoder struct{ Buf []byte }

func (e *Encoder) tag(field int, wire int) {
	e.Buf = binary.AppendUvarint(e.Buf, uint64(field)<<3|uint64(wire))
}

// Uvarint writes an unsigned varint field, always, zero included.
func (e *Encoder) Uvarint(field int, v uint64) {
	e.tag(field, Varint)
	e.Buf = binary.AppendUvarint(e.Buf, v)
}

// Int64 writes an int64 or int32 field, as protobuf's int64: negative
// values take ten bytes.
func (e *Encoder) Int64(field int, v int64) { e.Uvarint(field, uint64(v)) }

// Bool writes a bool field.
func (e *Encoder) Bool(field int, v bool) {
	var b uint64
	if v {
		b = 1
	}
	e.Uvarint(field, b)
}

// Double writes a double field.
func (e *Encoder) Double(field int, v float64) {
	e.tag(field, Fixed64)
	e.Buf = binary.LittleEndian.AppendUint64(e.Buf, math.Float64bits(v))
}

// Float writes a float field.
func (e *Encoder) Float(field int, v float32) {
	e.tag(field, Fixed32)
	e.Buf = binary.LittleEndian.AppendUint32(e.Buf, math.Float32bits(v))
}

// String writes a string field, always, empty included.
func (e *Encoder) String(field int, s string) {
	e.tag(field, Bytes)
	e.Buf = binary.AppendUvarint(e.Buf, uint64(len(s)))
	e.Buf = append(e.Buf, s...)
}

// BytesField writes a bytes field.
func (e *Encoder) BytesField(field int, b []byte) {
	e.tag(field, Bytes)
	e.Buf = binary.AppendUvarint(e.Buf, uint64(len(b)))
	e.Buf = append(e.Buf, b...)
}

// PackedFloats writes a packed repeated float field; nothing for none.
func (e *Encoder) PackedFloats(field int, v []float32) {
	if len(v) == 0 {
		return
	}
	e.tag(field, Bytes)
	e.Buf = binary.AppendUvarint(e.Buf, uint64(4*len(v)))
	for _, f := range v {
		e.Buf = binary.LittleEndian.AppendUint32(e.Buf, math.Float32bits(f))
	}
}

// PackedDoubles writes a packed repeated double field; nothing for none.
func (e *Encoder) PackedDoubles(field int, v []float64) {
	if len(v) == 0 {
		return
	}
	e.tag(field, Bytes)
	e.Buf = binary.AppendUvarint(e.Buf, uint64(8*len(v)))
	for _, f := range v {
		e.Buf = binary.LittleEndian.AppendUint64(e.Buf, math.Float64bits(f))
	}
}

// PackedUvarints writes a packed repeated varint field; nothing for none.
func (e *Encoder) PackedUvarints(field int, v []uint64) {
	if len(v) == 0 {
		return
	}
	n := 0
	for _, x := range v {
		n += uvarintLen(x)
	}
	e.tag(field, Bytes)
	e.Buf = binary.AppendUvarint(e.Buf, uint64(n))
	for _, x := range v {
		e.Buf = binary.AppendUvarint(e.Buf, x)
	}
}

// PackedInt64s writes a packed repeated int64 or int32 field, negative
// values sign-extended to ten bytes as protobuf has it; nothing for none.
func (e *Encoder) PackedInt64s(field int, v []int64) {
	if len(v) == 0 {
		return
	}
	n := 0
	for _, x := range v {
		n += uvarintLen(uint64(x))
	}
	e.tag(field, Bytes)
	e.Buf = binary.AppendUvarint(e.Buf, uint64(n))
	for _, x := range v {
		e.Buf = binary.AppendUvarint(e.Buf, uint64(x))
	}
}

// PackedBools writes a packed repeated bool field; nothing for none.
func (e *Encoder) PackedBools(field int, v []bool) {
	if len(v) == 0 {
		return
	}
	e.tag(field, Bytes)
	e.Buf = binary.AppendUvarint(e.Buf, uint64(len(v)))
	for _, b := range v {
		if b {
			e.Buf = append(e.Buf, 1)
		} else {
			e.Buf = append(e.Buf, 0)
		}
	}
}

func uvarintLen(x uint64) int {
	n := 1
	for x >= 0x80 {
		x >>= 7
		n++
	}
	return n
}

// Message writes a nested message field, whose fields fill writes. Its
// length is not known until it is written, so room is left for the
// longest length prefix and the message moved down over what it did not
// need.
func (e *Encoder) Message(field int, fill func(*Encoder)) {
	e.tag(field, Bytes)
	start := len(e.Buf)
	e.Buf = append(e.Buf, 0, 0, 0, 0, 0)
	fill(e)
	n := len(e.Buf) - start - 5
	var prefix [binary.MaxVarintLen64]byte
	p := binary.PutUvarint(prefix[:], uint64(n))
	copy(e.Buf[start:], prefix[:p])
	copy(e.Buf[start+p:], e.Buf[start+5:])
	e.Buf = e.Buf[:start+p+n]
}

// Field is one field read from a message.
type Field struct {
	Num  int
	Wire int
	// Varint holds a varint's value, a fixed64's bits or a fixed32's.
	Varint uint64
	// Bytes holds a length-delimited field's bytes, aliasing the input.
	Bytes []byte
}

// Int64 is a varint as protobuf's int64 or int32.
func (f Field) Int64() int64 { return int64(f.Varint) }

// Double is a fixed64 as a double.
func (f Field) Double() float64 { return math.Float64frombits(f.Varint) }

// Float is a fixed32 as a float.
func (f Field) Float() float32 { return math.Float32frombits(uint32(f.Varint)) }

// Bool is a varint as a bool.
func (f Field) Bool() bool { return f.Varint != 0 }

// String is a length-delimited field as a string.
func (f Field) String() string { return string(f.Bytes) }

// Floats reads a repeated float field, packed or not, appending to dst.
func (f Field) Floats(dst []float32) ([]float32, error) {
	switch f.Wire {
	case Fixed32:
		return append(dst, f.Float()), nil
	case Bytes:
		if len(f.Bytes)%4 != 0 {
			return dst, ErrMalformed
		}
		for i := 0; i < len(f.Bytes); i += 4 {
			dst = append(dst, math.Float32frombits(binary.LittleEndian.Uint32(f.Bytes[i:])))
		}
		return dst, nil
	}
	return dst, ErrMalformed
}

// Doubles reads a repeated double field, packed or not, appending to dst.
func (f Field) Doubles(dst []float64) ([]float64, error) {
	switch f.Wire {
	case Fixed64:
		return append(dst, f.Double()), nil
	case Bytes:
		if len(f.Bytes)%8 != 0 {
			return dst, ErrMalformed
		}
		for i := 0; i < len(f.Bytes); i += 8 {
			dst = append(dst, math.Float64frombits(binary.LittleEndian.Uint64(f.Bytes[i:])))
		}
		return dst, nil
	}
	return dst, ErrMalformed
}

// Uvarints reads a repeated varint field, packed or not, appending to dst.
func (f Field) Uvarints(dst []uint64) ([]uint64, error) {
	switch f.Wire {
	case Varint:
		return append(dst, f.Varint), nil
	case Bytes:
		b := f.Bytes
		for len(b) > 0 {
			v, n := binary.Uvarint(b)
			if n <= 0 {
				return dst, ErrMalformed
			}
			dst = append(dst, v)
			b = b[n:]
		}
		return dst, nil
	}
	return dst, ErrMalformed
}

// Each calls fn with each field of msg in order, stopping at fn's first
// error.
func Each(msg []byte, fn func(Field) error) error {
	for len(msg) > 0 {
		key, n := binary.Uvarint(msg)
		if n <= 0 || key>>3 == 0 || key>>3 > math.MaxInt32 {
			return ErrMalformed
		}
		msg = msg[n:]
		f := Field{Num: int(key >> 3), Wire: int(key & 7)}
		switch f.Wire {
		case Varint:
			f.Varint, n = binary.Uvarint(msg)
			if n <= 0 {
				return ErrMalformed
			}
			msg = msg[n:]
		case Fixed64:
			if len(msg) < 8 {
				return ErrMalformed
			}
			f.Varint, msg = binary.LittleEndian.Uint64(msg), msg[8:]
		case Fixed32:
			if len(msg) < 4 {
				return ErrMalformed
			}
			f.Varint, msg = uint64(binary.LittleEndian.Uint32(msg)), msg[4:]
		case Bytes:
			l, n := binary.Uvarint(msg)
			if n <= 0 || l > uint64(len(msg)-n) {
				return ErrMalformed
			}
			f.Bytes, msg = msg[n:n+int(l)], msg[n+int(l):]
		default:
			return ErrMalformed
		}
		if err := fn(f); err != nil {
			return err
		}
	}
	return nil
}
