// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"net"
	"time"
)

// Decimal is a CQL decimal: Unscaled × 10^-Scale.
type Decimal struct {
	Unscaled *big.Int
	Scale    int32
}

// String is the decimal in plain notation.
func (d Decimal) String() string {
	if d.Unscaled == nil {
		return "0"
	}
	s := d.Unscaled.String()
	neg := s[0] == '-'
	if neg {
		s = s[1:]
	}
	switch {
	case d.Scale <= 0:
		for range -d.Scale {
			s += "0"
		}
	case int(d.Scale) >= len(s):
		s = "0." + zeros(int(d.Scale)-len(s)) + s
	default:
		s = s[:len(s)-int(d.Scale)] + "." + s[len(s)-int(d.Scale):]
	}
	if neg {
		return "-" + s
	}
	return s
}

func zeros(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = '0'
	}
	return string(b)
}

// ParseDecimal parses a decimal in plain or exponent notation.
func ParseDecimal(s string) (Decimal, error) {
	mant, exp := s, 0
	for i := 0; i < len(s); i++ {
		if s[i] == 'e' || s[i] == 'E' {
			if _, err := fmt.Sscan(s[i+1:], &exp); err != nil {
				return Decimal{}, fmt.Errorf("cassandra: invalid decimal %q", s)
			}
			mant = s[:i]
			break
		}
	}
	scale := 0
	digits := make([]byte, 0, len(mant))
	seenDot := false
	for i := 0; i < len(mant); i++ {
		c := mant[i]
		switch {
		case c == '.' && !seenDot:
			seenDot = true
		case (c == '-' || c == '+') && i == 0:
			digits = append(digits, c)
		case c >= '0' && c <= '9':
			digits = append(digits, c)
			if seenDot {
				scale++
			}
		default:
			return Decimal{}, fmt.Errorf("cassandra: invalid decimal %q", s)
		}
	}
	n, ok := new(big.Int).SetString(string(digits), 10)
	if !ok {
		return Decimal{}, fmt.Errorf("cassandra: invalid decimal %q", s)
	}
	return Decimal{Unscaled: n, Scale: int32(scale - exp)}, nil
}

// Duration is a CQL duration: months, days and nanoseconds, kept apart as
// their lengths vary.
type Duration struct {
	Months, Days int32
	Nanoseconds  int64
}

// String is the duration in CQL's notation, such as 1mo2d3ns.
func (d Duration) String() string {
	s := ""
	if d.Months != 0 {
		s += fmt.Sprintf("%dmo", d.Months)
	}
	if d.Days != 0 {
		s += fmt.Sprintf("%dd", d.Days)
	}
	if d.Nanoseconds != 0 || s == "" {
		s += fmt.Sprintf("%dns", d.Nanoseconds)
	}
	return s
}

// dateEpoch is the date value of 1970-01-01: dates are days, centred on 2^31.
const dateEpoch = 1 << 31

// decode is a value as its natural Go type; see Iter.Values.
func decode(t *Type, b []byte) (any, error) {
	if b == nil {
		return nil, nil
	}
	bad := func() (any, error) {
		return nil, fmt.Errorf("cassandra: malformed %s value of %d bytes", t, len(b))
	}
	switch t.ID {
	case TypeASCII, TypeVarchar:
		return string(b), nil
	case TypeBlob:
		return append([]byte{}, b...), nil
	case TypeBigint, TypeCounter:
		if len(b) != 8 {
			return bad()
		}
		return int64(binary.BigEndian.Uint64(b)), nil
	case TypeInt:
		if len(b) != 4 {
			return bad()
		}
		return int32(binary.BigEndian.Uint32(b)), nil
	case TypeSmallint:
		if len(b) != 2 {
			return bad()
		}
		return int16(binary.BigEndian.Uint16(b)), nil
	case TypeTinyint:
		if len(b) != 1 {
			return bad()
		}
		return int8(b[0]), nil
	case TypeBoolean:
		if len(b) != 1 {
			return bad()
		}
		return b[0] != 0, nil
	case TypeDouble:
		if len(b) != 8 {
			return bad()
		}
		return math.Float64frombits(binary.BigEndian.Uint64(b)), nil
	case TypeFloat:
		if len(b) != 4 {
			return bad()
		}
		return math.Float32frombits(binary.BigEndian.Uint32(b)), nil
	case TypeTimestamp:
		if len(b) != 8 {
			return bad()
		}
		return time.UnixMilli(int64(binary.BigEndian.Uint64(b))).UTC(), nil
	case TypeDate:
		if len(b) != 4 {
			return bad()
		}
		days := int64(binary.BigEndian.Uint32(b)) - dateEpoch
		return time.Unix(days*86400, 0).UTC(), nil
	case TypeTime:
		if len(b) != 8 {
			return bad()
		}
		return time.Duration(binary.BigEndian.Uint64(b)), nil
	case TypeUUID, TypeTimeUUID:
		if len(b) != 16 {
			return bad()
		}
		return UUID(b), nil
	case TypeVarint:
		if len(b) == 0 {
			return bad()
		}
		return varint(b), nil
	case TypeDecimal:
		if len(b) < 5 {
			return bad()
		}
		return Decimal{Unscaled: varint(b[4:]), Scale: int32(binary.BigEndian.Uint32(b))}, nil
	case TypeInet:
		if len(b) != 4 && len(b) != 16 {
			return bad()
		}
		return net.IP(append([]byte{}, b...)), nil
	case TypeDuration:
		r := vintReader{b: b}
		d := Duration{Months: int32(r.signed()), Days: int32(r.signed()), Nanoseconds: r.signed()}
		if r.err || len(r.b) != 0 {
			return bad()
		}
		return d, nil
	case TypeList, TypeSet:
		if t.Elem == nil {
			return bad()
		}
		r := reader{b: b}
		n := int(r.int())
		if n < 0 || n > len(b) {
			return bad()
		}
		out := make([]any, 0, n)
		for range n {
			v, err := decode(t.Elem, r.bytes())
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		if r.err != nil {
			return bad()
		}
		return out, nil
	case TypeMap:
		if t.Key == nil || t.Elem == nil {
			return bad()
		}
		r := reader{b: b}
		n := int(r.int())
		if n < 0 || n > len(b) {
			return bad()
		}
		out := make(map[any]any, n)
		for range n {
			k, err := decode(t.Key, r.bytes())
			if err != nil {
				return nil, err
			}
			v, err := decode(t.Elem, r.bytes())
			if err != nil {
				return nil, err
			}
			out[mapKey(k)] = v
		}
		if r.err != nil {
			return bad()
		}
		return out, nil
	case TypeUDT:
		r := reader{b: b}
		out := make(map[string]any, len(t.Fields))
		for i := range t.Fields {
			if len(r.b) == 0 {
				out[t.Fields[i].Name] = nil
				continue
			}
			v, err := decode(&t.Fields[i].Type, r.bytes())
			if err != nil {
				return nil, err
			}
			out[t.Fields[i].Name] = v
		}
		if r.err != nil {
			return bad()
		}
		return out, nil
	case TypeTuple:
		r := reader{b: b}
		out := make([]any, len(t.Elems))
		for i := range t.Elems {
			if len(r.b) == 0 {
				break
			}
			v, err := decode(&t.Elems[i], r.bytes())
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		if r.err != nil {
			return bad()
		}
		return out, nil
	case TypeCustom:
		if t.Elem != nil {
			return decodeVector(t, b)
		}
		return append([]byte{}, b...), nil
	}
	return append([]byte{}, b...), nil
}

// mapKey makes a decoded map key comparable: a blob becomes a string, and a
// collection its printed form.
func mapKey(k any) any {
	switch v := k.(type) {
	case []byte:
		return string(v)
	case []any, map[any]any, map[string]any, net.IP:
		return fmt.Sprint(v)
	case *big.Int:
		return v.String()
	case Decimal:
		return v.String()
	}
	return k
}

func decodeVector(t *Type, b []byte) (any, error) {
	size := fixedSize(t.Elem.ID)
	if t.Elem.ID == TypeFloat {
		if len(b) != 4*t.Dimension {
			return nil, fmt.Errorf("cassandra: malformed %s value of %d bytes", t, len(b))
		}
		out := make([]float32, t.Dimension)
		for i := range out {
			out[i] = math.Float32frombits(binary.BigEndian.Uint32(b[4*i:]))
		}
		return out, nil
	}
	out := make([]any, 0, t.Dimension)
	for range t.Dimension {
		var elem []byte
		if size > 0 {
			if len(b) < size {
				return nil, fmt.Errorf("cassandra: malformed %s value", t)
			}
			elem, b = b[:size], b[size:]
		} else {
			r := vintReader{b: b}
			n := r.unsigned()
			if r.err || n > uint64(len(r.b)) {
				return nil, fmt.Errorf("cassandra: malformed %s value", t)
			}
			elem, b = r.b[:n], r.b[n:]
		}
		v, err := decode(t.Elem, elem)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	if len(b) != 0 {
		return nil, fmt.Errorf("cassandra: malformed %s value", t)
	}
	return out, nil
}

// varint decodes a two's complement big-endian integer.
func varint(b []byte) *big.Int {
	n := new(big.Int).SetBytes(b)
	if len(b) > 0 && b[0]&0x80 != 0 {
		n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(len(b))*8))
	}
	return n
}

// appendVarint encodes n as the shortest two's complement big-endian bytes.
func appendVarint(dst []byte, n *big.Int) []byte {
	switch n.Sign() {
	case 0:
		return append(dst, 0)
	case 1:
		b := n.Bytes()
		if b[0]&0x80 != 0 {
			dst = append(dst, 0)
		}
		return append(dst, b...)
	}
	// Negative: 2^(8k) + n, for the least k that keeps the sign bit set.
	k := (n.BitLen() + 8) / 8
	m := new(big.Int).Add(new(big.Int).Lsh(big.NewInt(1), uint(k)*8), n)
	b := m.Bytes()
	for len(b) < k {
		b = append([]byte{0}, b...)
	}
	if len(b) > 1 && b[0] == 0xff && b[1]&0x80 != 0 {
		b = b[1:]
	}
	return append(dst, b...)
}

// vintReader reads the variable-length integers of durations and vectors.
type vintReader struct {
	b   []byte
	err bool
}

func (r *vintReader) unsigned() uint64 {
	if len(r.b) == 0 {
		r.err = true
		return 0
	}
	first := r.b[0]
	extra := 0
	for extra < 8 && first&(0x80>>extra) != 0 {
		extra++
	}
	if len(r.b) < 1+extra {
		r.err = true
		return 0
	}
	v := uint64(first) & (0xff >> extra)
	if extra == 8 {
		v = 0
	}
	for i := 1; i <= extra; i++ {
		v = v<<8 | uint64(r.b[i])
	}
	r.b = r.b[1+extra:]
	return v
}

func (r *vintReader) signed() int64 {
	u := r.unsigned()
	return int64(u>>1) ^ -int64(u&1)
}

func appendUvint(b []byte, v uint64) []byte {
	extra := 0
	for extra < 8 && v >= uint64(1)<<(7*(extra+1)) {
		extra++
	}
	var buf [9]byte
	for i := extra; i >= 1; i-- {
		buf[i] = byte(v)
		v >>= 8
	}
	if extra == 8 {
		buf[0] = 0xff
	} else {
		buf[0] = byte(v) | byte(uint16(0xff00)>>extra)
	}
	return append(b, buf[:1+extra]...)
}

func appendVint(b []byte, v int64) []byte {
	return appendUvint(b, uint64(v<<1)^uint64(v>>63))
}
