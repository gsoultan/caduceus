// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import "strconv"

// digitsBytes is how many bytes a group of fewer than nine decimal digits
// takes in MySQL's binary DECIMAL.
var digitsBytes = [10]int{0, 1, 1, 2, 2, 3, 3, 4, 4, 4}

// decimal reads a DECIMAL(precision, scale) in MySQL's binary form: groups of
// nine digits in four big-endian bytes, a shorter leading and trailing group,
// the sign in the top bit, and a negative number with every bit inverted.
func decimal(b []byte, precision, scale int) (any, int, error) {
	if precision < 1 || precision > 65 || scale > 30 || scale > precision {
		return nil, -1, nil
	}
	intg := precision - scale
	intg0, intg0x := intg/9, intg%9
	frac0, frac0x := scale/9, scale%9
	size := intg0*4 + digitsBytes[intg0x] + frac0*4 + digitsBytes[frac0x]
	if len(b) < size {
		return nil, -1, nil
	}
	buf := make([]byte, size)
	copy(buf, b)
	negative := buf[0]&0x80 == 0
	buf[0] ^= 0x80
	if negative {
		for i := range buf {
			buf[i] ^= 0xff
		}
	}
	out := make([]byte, 0, precision+3)
	if negative {
		out = append(out, '-')
	}
	start := len(out)
	pos := 0
	group := func(n, digits int, pad bool) {
		v := beUint(buf[pos : pos+n])
		pos += n
		s := strconv.FormatUint(v, 10)
		if pad {
			for range digits - len(s) {
				out = append(out, '0')
			}
		}
		out = append(out, s...)
	}
	if intg0x > 0 {
		group(digitsBytes[intg0x], intg0x, true)
	}
	for range intg0 {
		group(4, 9, true)
	}
	// Drop leading zeros, keeping one.
	digits := out[start:]
	i := 0
	for i < len(digits)-1 && digits[i] == '0' {
		i++
	}
	if len(digits) == 0 {
		out = append(out, '0')
	} else if i > 0 {
		out = append(out[:start], digits[i:]...)
	}
	if scale > 0 {
		out = append(out, '.')
		for range frac0 {
			group(4, 9, true)
		}
		if frac0x > 0 {
			group(digitsBytes[frac0x], frac0x, true)
		}
	}
	if negative && isZero(out[1:]) {
		out = out[1:]
	}
	return string(out), size, nil
}

func isZero(s []byte) bool {
	for _, c := range s {
		if c != '0' && c != '.' {
			return false
		}
	}
	return true
}
