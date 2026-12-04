// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import "encoding/binary"

// reader reads the fields of an event front to back. The first read past the
// end sets bad, after which every read returns zero values; the caller checks
// bad once, at the end, instead of after every field.
type reader struct {
	b   []byte
	bad bool
}

func (r *reader) take(n int) []byte {
	if n < 0 || n > len(r.b) || r.bad {
		r.bad = true
		r.b = nil
		return nil
	}
	p := r.b[:n:n]
	r.b = r.b[n:]
	return p
}

func (r *reader) u8() byte {
	if p := r.take(1); p != nil {
		return p[0]
	}
	return 0
}

func (r *reader) u16() uint16 {
	if p := r.take(2); p != nil {
		return binary.LittleEndian.Uint16(p)
	}
	return 0
}

func (r *reader) u32() uint32 {
	if p := r.take(4); p != nil {
		return binary.LittleEndian.Uint32(p)
	}
	return 0
}

func (r *reader) u64() uint64 {
	if p := r.take(8); p != nil {
		return binary.LittleEndian.Uint64(p)
	}
	return 0
}

// uint reads an unsigned little-endian integer of n bytes, 1 to 8.
func (r *reader) uint(n int) uint64 {
	return leUint(r.take(n))
}

func leUint(p []byte) uint64 {
	var v uint64
	for i := len(p) - 1; i >= 0; i-- {
		v = v<<8 | uint64(p[i])
	}
	return v
}

func beUint(p []byte) uint64 {
	var v uint64
	for _, c := range p {
		v = v<<8 | uint64(c)
	}
	return v
}

// lenenc reads a length-encoded integer.
func (r *reader) lenenc() uint64 {
	switch c := r.u8(); c {
	case 0xfc:
		return uint64(r.u16())
	case 0xfd:
		return r.uint(3)
	case 0xfe:
		return r.u64()
	case 0xfb, 0xff:
		// NULL and the error marker are not lengths.
		r.bad = true
		return 0
	default:
		return uint64(c)
	}
}

// count reads a length-encoded count of things of at least min bytes each,
// refusing one the rest of the event cannot hold, so that a hostile count
// never sizes an allocation.
func (r *reader) count(min int) int {
	n := r.lenenc()
	if r.bad || n > uint64(len(r.b)/max(min, 1)) {
		r.bad = true
		return 0
	}
	return int(n)
}

// lenencBytes reads a length-encoded string.
func (r *reader) lenencBytes() []byte {
	n := r.lenenc()
	if r.bad || n > uint64(len(r.b)) {
		r.bad = true
		return nil
	}
	return r.take(int(n))
}

func (r *reader) rest() []byte {
	p := r.b
	r.b = nil
	return p
}
