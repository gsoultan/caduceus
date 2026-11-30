// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"errors"
	"math"
	"strconv"
	"unsafe"
)

var (
	errSyntax = errors.New("not a number")
	errRange  = errors.New("out of range")
)

// parseInt reads a decimal integer from text without converting it to a
// string first.
func parseInt(b []byte) (int64, error) {
	negative := len(b) > 0 && b[0] == '-'
	digits := b
	if negative || len(b) > 0 && b[0] == '+' {
		digits = b[1:]
	}
	u, err := parseUint(digits)
	if err != nil {
		return 0, err
	}
	if negative {
		if u > 1<<63 {
			return 0, errRange
		}
		return -int64(u), nil
	}
	if u > math.MaxInt64 {
		return 0, errRange
	}
	return int64(u), nil
}

func parseUint(b []byte) (uint64, error) {
	if len(b) == 0 || len(b) > 20 {
		if len(b) == 0 {
			return 0, errSyntax
		}
		return 0, errRange
	}
	var n uint64
	for _, ch := range b {
		if ch < '0' || ch > '9' {
			return 0, errSyntax
		}
		d := uint64(ch - '0')
		if n > (math.MaxUint64-d)/10 {
			return 0, errRange
		}
		n = n*10 + d
	}
	return n, nil
}

// parseFloat reads a float from text. The string it passes strconv aliases b
// and does not outlive the call.
func parseFloat(b []byte, bits int) (float64, error) {
	if len(b) == 0 {
		return 0, errSyntax
	}
	if f, ok := fastFloat(b); ok && bits == 64 {
		return f, nil
	}
	f, err := strconv.ParseFloat(unsafe.String(&b[0], len(b)), bits)
	if err != nil {
		return 0, errSyntax
	}
	return f, nil
}

func appendInt(b []byte, v int64) []byte { return strconv.AppendInt(b, v, 10) }

// pow10 are the powers of ten a float64 holds exactly.
var pow10 = [...]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
	1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22}

// fastFloat reads a plain decimal, such as "-123.25", of at most 15 digits,
// which is what DOUBLE and DECIMAL columns mostly hold. Its digits and its
// power of ten are then both exact in a float64, and one division, which IEEE
// rounds correctly, gives the same float strconv would. Anything else, an
// exponent or more digits, reports false and goes to strconv.
func fastFloat(b []byte) (float64, bool) {
	negative := b[0] == '-'
	if negative {
		b = b[1:]
	}
	var mantissa uint64
	digits, scale := 0, -1
	for i, ch := range b {
		switch {
		case ch >= '0' && ch <= '9':
			mantissa = mantissa*10 + uint64(ch-'0')
			digits++
		case ch == '.' && scale < 0:
			scale = len(b) - i - 1
		default:
			return 0, false
		}
	}
	if digits == 0 || digits > 15 {
		return 0, false
	}
	scale = max(scale, 0)
	f := float64(mantissa) / pow10[scale]
	if negative {
		f = -f
	}
	return f, true
}
