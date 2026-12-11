// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package numtext parses numbers written as text, as protocols send them,
// straight from the bytes read. The plain decimals that columns mostly hold,
// integers of up to 18 digits and floats of up to 15, take a loop of their
// own, about three times faster than strconv; anything else goes to strconv.
// Results and errors are strconv's.
package numtext

import (
	"strconv"
	"strings"
	"unsafe"
)

// ParseInt is strconv.ParseInt(string(b), 10, bitSize).
func ParseInt(b []byte, bitSize int) (int64, error) {
	if v, ok := fastInt(b); ok && fits(v, bitSize) {
		return v, nil
	}
	v, err := strconv.ParseInt(alias(b), 10, bitSize)
	return v, owned(err)
}

// ParseUint is strconv.ParseUint(string(b), 10, bitSize).
func ParseUint(b []byte, bitSize int) (uint64, error) {
	if bitSize == 0 {
		bitSize = strconv.IntSize
	}
	if v, ok := fastInt(b); ok && b[0] != '-' && b[0] != '+' && fits(v, bitSize+1) {
		return uint64(v), nil
	}
	v, err := strconv.ParseUint(alias(b), 10, bitSize)
	return v, owned(err)
}

// ParseFloat is strconv.ParseFloat(string(b), bitSize).
func ParseFloat(b []byte, bitSize int) (float64, error) {
	if bitSize == 64 {
		if f, ok := fastFloat(b); ok {
			return f, nil
		}
	}
	f, err := strconv.ParseFloat(alias(b), bitSize)
	return f, owned(err)
}

// alias is b as a string without a copy. It must not outlive the call it
// is passed to, which owned makes sure of for strconv's errors.
func alias(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }

// owned gives an error from strconv a copy of the text it quotes, which
// otherwise aliases bytes the caller goes on to reuse.
func owned(err error) error {
	if e, ok := err.(*strconv.NumError); ok {
		return &strconv.NumError{Func: e.Func, Num: strings.Clone(e.Num), Err: e.Err}
	}
	return err
}

// fastInt reads an optionally signed decimal of 1 to 18 digits, which cannot
// overflow an int64. Anything else reports false.
func fastInt(b []byte) (int64, bool) {
	digits := b
	if len(b) > 0 && (b[0] == '-' || b[0] == '+') {
		digits = b[1:]
	}
	if len(digits) == 0 || len(digits) > 18 {
		return 0, false
	}
	var n int64
	for _, ch := range digits {
		if ch < '0' || ch > '9' {
			return 0, false
		}
		n = n*10 + int64(ch-'0')
	}
	if b[0] == '-' {
		n = -n
	}
	return n, true
}

// fits reports whether v is within a signed integer of bitSize bits, 0
// meaning an int.
func fits(v int64, bitSize int) bool {
	if bitSize == 0 {
		bitSize = strconv.IntSize
	}
	if bitSize >= 64 {
		return true
	}
	limit := int64(1) << (bitSize - 1)
	return v >= -limit && v < limit
}

// pow10 are the powers of ten a float64 holds exactly.
var pow10 = [...]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
	1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22}

// fastFloat reads a plain decimal, such as "-123.25", of at most 15 digits.
// Its digits and its power of ten are then both exact in a float64, and one
// division, which IEEE rounds correctly, gives the float strconv would.
// Anything else, an exponent or more digits, reports false.
func fastFloat(b []byte) (float64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	negative := b[0] == '-'
	if negative || b[0] == '+' {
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
