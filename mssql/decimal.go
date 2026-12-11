// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"github.com/gsoultan/caduceus/internal/numtext"
	"math"
	"math/bits"
	"strconv"
)

// A decimal or numeric value is a sign byte, 1 for positive, and the
// magnitude as a little-endian integer of 4, 8, 12 or 16 bytes, scaled by
// 10^scale.

func decimalParts(v []byte) (negative bool, hi, lo uint64, ok bool) {
	if len(v) < 2 || len(v) > 17 {
		return false, 0, 0, false
	}
	var m [16]byte
	copy(m[:], v[1:])
	return v[0] == 0, binary.LittleEndian.Uint64(m[8:]), binary.LittleEndian.Uint64(m[:8]), true
}

// appendDecimal appends the decimal as text, such as -12.50.
func appendDecimal(b []byte, v []byte, scale int) ([]byte, bool) {
	negative, hi, lo, ok := decimalParts(v)
	if !ok {
		return b, false
	}
	return appendScaled(b, negative, hi, lo, scale), true
}

// appendScaled appends hi:lo / 10^scale.
func appendScaled(b []byte, negative bool, hi, lo uint64, scale int) []byte {
	var digits [40]byte
	d := appendUint128(digits[:0], hi, lo)
	if negative && (hi != 0 || lo != 0) {
		b = append(b, '-')
	}
	if scale <= 0 {
		return append(b, d...)
	}
	if len(d) <= scale {
		b = append(b, '0', '.')
		for range scale - len(d) {
			b = append(b, '0')
		}
		return append(b, d...)
	}
	b = append(b, d[:len(d)-scale]...)
	b = append(b, '.')
	return append(b, d[len(d)-scale:]...)
}

// appendUint128 appends hi:lo in decimal.
func appendUint128(b []byte, hi, lo uint64) []byte {
	if hi == 0 {
		return strconv.AppendUint(b, lo, 10)
	}
	const chunk = 1e19
	var parts [3]uint64
	n := 0
	for hi != 0 {
		var r uint64
		hi, r = bits.Div64(0, hi, chunk)
		lo, r = bits.Div64(r, lo, chunk)
		parts[n] = r
		n++
	}
	b = strconv.AppendUint(b, lo, 10)
	for i := n - 1; i >= 0; i-- {
		s := strconv.AppendUint(nil, parts[i], 10)
		for range 19 - len(s) {
			b = append(b, '0')
		}
		b = append(b, s...)
	}
	return b
}

var pow10 = [...]float64{1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11,
	1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22}

// scaledFloat is hi:lo / 10^scale as the nearest float64: exactly, when both
// are exact in a float64, else through the decimal text.
func scaledFloat(negative bool, hi, lo uint64, scale int) float64 {
	var f float64
	if hi == 0 && lo < 1<<53 && scale < len(pow10) {
		f = float64(lo) / pow10[scale]
	} else {
		var buf [48]byte
		f, _ = numtext.ParseFloat(appendScaled(buf[:0], false, hi, lo, scale), 64)
	}
	if negative {
		return -f
	}
	return f
}

// scaledInt is hi:lo / 10^scale if that is an integer in range.
func scaledInt(negative bool, hi, lo uint64, scale int) (int64, bool) {
	for range scale {
		var r uint64
		hi, r = bits.Div64(0, hi, 10)
		lo, r = bits.Div64(r, lo, 10)
		if r != 0 {
			return 0, false
		}
	}
	switch {
	case hi != 0:
		return 0, false
	case negative && lo <= 1<<63:
		return int64(-lo), true
	case !negative && lo <= math.MaxInt64:
		return int64(lo), true
	}
	return 0, false
}

// money is a money or smallmoney value in ten-thousandths.
func money(v []byte) (int64, bool) {
	switch len(v) {
	case 4:
		return int64(int32(binary.LittleEndian.Uint32(v))), true
	case 8:
		return int64(binary.LittleEndian.Uint32(v))<<32 | int64(binary.LittleEndian.Uint32(v[4:])), true
	}
	return 0, false
}

// moneyParts is a money value as decimalParts gives a decimal.
func moneyParts(v []byte) (negative bool, hi, lo uint64, ok bool) {
	m, ok := money(v)
	if m < 0 {
		return true, 0, uint64(-m), ok
	}
	return false, 0, uint64(m), ok
}
