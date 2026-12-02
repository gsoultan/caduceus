// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/netip"
	"strings"
	"time"
)

// fixedEncoder encodes a column of a fixed-width type.
type fixedEncoder struct {
	fixedColumn
	buf []byte
}

func (e *fixedEncoder) rows() int              { return len(e.buf) / e.width }
func (e *fixedEncoder) truncate(n int)         { e.buf = e.buf[:n*e.width] }
func (e *fixedEncoder) prefix(b []byte) []byte { return b }
func (e *fixedEncoder) data(b []byte) []byte   { return append(b, e.buf...) }
func (e *fixedEncoder) appendZero()            { e.buf = append(e.buf, make([]byte, e.width)...) }

func (e *fixedEncoder) append(v any) error {
	switch e.kind {
	case kindInt8, kindInt16, kindInt32, kindInt64:
		n, err := toInt64(v)
		if err != nil {
			return err
		}
		if bits := 8 * e.width; bits < 64 && (n < -1<<(bits-1) || n >= 1<<(bits-1)) {
			return rangeError(n, fmt.Sprintf("Int%d", bits))
		}
		e.putUint(uint64(n))
	case kindUInt8, kindUInt16, kindUInt32, kindUInt64:
		n, err := toUint64(v)
		if err != nil {
			return err
		}
		if bits := 8 * e.width; bits < 64 && n >= 1<<bits {
			return rangeError(n, fmt.Sprintf("UInt%d", bits))
		}
		e.putUint(n)
	case kindBool:
		b, ok := v.(bool)
		if !ok {
			n, err := toInt64(v)
			if err != nil {
				return err
			}
			b = n != 0
		}
		e.buf = append(e.buf, boolByte(b))
	case kindFloat32:
		f, err := toFloat64(v)
		if err != nil {
			return err
		}
		e.buf = binary.LittleEndian.AppendUint32(e.buf, math.Float32bits(float32(f)))
	case kindBFloat16:
		f, err := toFloat64(v)
		if err != nil {
			return err
		}
		e.buf = binary.LittleEndian.AppendUint16(e.buf, uint16(math.Float32bits(float32(f))>>16))
	case kindFloat64:
		f, err := toFloat64(v)
		if err != nil {
			return err
		}
		e.buf = appendFloat64(e.buf, f)
	case kindDate, kindDate32, kindDateTime, kindDateTime64:
		return e.appendTime(v)
	case kindTime, kindTime64:
		n, err := toInt64(v)
		if err != nil {
			return err
		}
		if e.kind == kindTime {
			e.putUint(uint64(n / int64(time.Second)))
		} else {
			e.putUint(uint64(n / pow10[9-e.scale]))
		}
	default:
		return e.appendOther(v)
	}
	return nil
}

// putUint appends the low width bytes of n.
func (e *fixedEncoder) putUint(n uint64) {
	switch e.width {
	case 1:
		e.buf = append(e.buf, byte(n))
	case 2:
		e.buf = binary.LittleEndian.AppendUint16(e.buf, uint16(n))
	case 4:
		e.buf = binary.LittleEndian.AppendUint32(e.buf, uint32(n))
	default:
		e.buf = binary.LittleEndian.AppendUint64(e.buf, n)
	}
}

func (e *fixedEncoder) appendTime(v any) error {
	t, err := toTime(v)
	if err != nil {
		return err
	}
	switch e.kind {
	case kindDate, kindDate32:
		// A date is the calendar day the time shows, wherever it is.
		y, m, d := t.Date()
		days := time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Unix() / 86400
		if e.kind == kindDate && (days < 0 || days > math.MaxUint16) {
			return rangeError(t, "Date")
		}
		e.putUint(uint64(days))
	case kindDateTime:
		s := t.Unix()
		if s < 0 || s > math.MaxUint32 {
			return rangeError(t, "DateTime")
		}
		e.putUint(uint64(s))
	default:
		e.putUint(uint64(t.Unix()*pow10[e.scale] + int64(t.Nanosecond())/pow10[9-e.scale]))
	}
	return nil
}

func (e *fixedEncoder) appendOther(v any) error {
	switch e.kind {
	case kindFixedString:
		b, s, err := toBytes(v)
		if err != nil {
			return err
		}
		n := len(b) + len(s)
		if n > e.width {
			return fmt.Errorf("clickhouse: %d bytes into a FixedString(%d)", n, e.width)
		}
		e.buf = append(append(e.buf, b...), s...)
		e.buf = append(e.buf, make([]byte, e.width-n)...)
	case kindEnum8, kindEnum16:
		return e.appendEnum(v)
	case kindUUID:
		u, err := toUUID(v)
		if err != nil {
			return err
		}
		wire := uuidBytes(u[:])
		e.buf = append(e.buf, wire[:]...)
	case kindIPv4, kindIPv6:
		return e.appendAddr(v)
	case kindDecimal, kindInt128, kindInt256, kindUInt128, kindUInt256:
		return e.appendBig(v)
	case kindNothing:
		e.appendZero()
	default:
		return fmt.Errorf("clickhouse: cannot encode a %T", v)
	}
	return nil
}

func (e *fixedEncoder) appendEnum(v any) error {
	n, err := toInt64(v)
	if err == nil {
		// A number must be one of the enum's own: 300 used to go into an
		// Enum8 as 44, which named another value or none.
		if _, ok := e.enum.names[n]; !ok {
			return fmt.Errorf("clickhouse: %d is not a value of the enum", n)
		}
	} else {
		_, s, serr := toBytes(v)
		value, ok := e.enum.values[s]
		if serr != nil || !ok {
			return fmt.Errorf("clickhouse: %v is not a value of the enum", v)
		}
		n = value
	}
	e.putUint(uint64(n))
	return nil
}

func toUUID(v any) ([16]byte, error) {
	switch x := v.(type) {
	case [16]byte:
		return x, nil
	case []byte:
		if len(x) == 16 {
			return [16]byte(x), nil
		}
	case string:
		s := strings.ReplaceAll(x, "-", "")
		var u [16]byte
		if len(s) == 32 {
			if _, err := hex.Decode(u[:], []byte(s)); err == nil {
				return u, nil
			}
		}
		return u, fmt.Errorf("clickhouse: %q is not a UUID", x)
	case fmt.Stringer:
		return toUUID(x.String())
	}
	return [16]byte{}, convertError(v, "a UUID")
}

func (e *fixedEncoder) appendAddr(v any) error {
	var addr netip.Addr
	switch x := v.(type) {
	case netip.Addr:
		addr = x
	case net.IP:
		a, ok := netip.AddrFromSlice(x)
		if !ok {
			return convertError(v, "an IP address")
		}
		addr = a
	case string:
		a, err := netip.ParseAddr(x)
		if err != nil {
			return err
		}
		addr = a
	default:
		return convertError(v, "an IP address")
	}
	if e.kind == kindIPv4 {
		addr = addr.Unmap()
		if !addr.Is4() {
			return fmt.Errorf("clickhouse: %s is not an IPv4 address", addr)
		}
		a := addr.As4()
		e.buf = binary.LittleEndian.AppendUint32(e.buf, binary.BigEndian.Uint32(a[:]))
		return nil
	}
	a := addr.As16()
	e.buf = append(e.buf, a[:]...)
	return nil
}

// appendBig appends a decimal, or a 128 or 256 bit integer: two's
// complement, little-endian.
func (e *fixedEncoder) appendBig(v any) error {
	n, err := e.toBig(v)
	if err != nil {
		return err
	}
	bits := uint(8 * e.width)
	limit := new(big.Int).Lsh(big.NewInt(1), bits)
	unsigned := e.kind == kindUInt128 || e.kind == kindUInt256
	if unsigned && (n.Sign() < 0 || n.Cmp(limit) >= 0) ||
		!unsigned && n.CmpAbs(new(big.Int).Rsh(limit, 1)) >= 0 {
		return rangeError(n, fmt.Sprintf("%d bits", bits))
	}
	if n.Sign() < 0 {
		n = new(big.Int).Add(n, limit)
	}
	be := n.FillBytes(make([]byte, e.width))
	for i := len(be) - 1; i >= 0; i-- {
		e.buf = append(e.buf, be[i])
	}
	return nil
}

// toBig is v as an integer: for a decimal, its value times 10^scale.
func (e *fixedEncoder) toBig(v any) (*big.Int, error) {
	if e.kind != kindDecimal {
		switch x := v.(type) {
		case *big.Int:
			if x == nil {
				return nil, convertError(v, "an integer")
			}
			return new(big.Int).Set(x), nil
		case big.Int:
			return new(big.Int).Set(&x), nil
		case string:
			n, ok := new(big.Int).SetString(x, 10)
			if !ok {
				return nil, fmt.Errorf("clickhouse: %q is not an integer", x)
			}
			return n, nil
		}
		if u, ok := v.(uint64); ok {
			return new(big.Int).SetUint64(u), nil
		}
		n, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		return big.NewInt(n), nil
	}
	var r *big.Rat
	switch x := v.(type) {
	case string:
		var ok bool
		if r, ok = new(big.Rat).SetString(x); !ok {
			return nil, fmt.Errorf("clickhouse: %q is not a decimal", x)
		}
	case float64:
		r = new(big.Rat).SetFloat64(x)
	case float32:
		r = new(big.Rat).SetFloat64(float64(x))
	case *big.Rat:
		if x == nil {
			return nil, convertError(v, "a decimal")
		}
		r = x
	case *big.Int:
		if x == nil {
			return nil, convertError(v, "a decimal")
		}
		r = new(big.Rat).SetInt(x)
	case fmt.Stringer:
		return e.toBig(x.String())
	default:
		n, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		r = new(big.Rat).SetInt64(n)
	}
	if r == nil {
		return nil, convertError(v, "a decimal")
	}
	scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(e.scale)), nil)))
	if !scaled.IsInt() {
		return nil, fmt.Errorf("clickhouse: %v has more than %d decimal places", v, e.scale)
	}
	return scaled.Num(), nil
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}
