// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import "encoding/binary"

// readLenenc reads a length-encoded integer from the front of b and returns it,
// whether it was the NULL marker 0xfb, and how many bytes it took. n is 0 when
// b is too short.
func readLenenc(b []byte) (v uint64, null bool, n int) {
	if len(b) == 0 {
		return 0, false, 0
	}
	switch b[0] {
	case 0xfb:
		return 0, true, 1
	case 0xfc:
		if len(b) < 3 {
			return 0, false, 0
		}
		return uint64(binary.LittleEndian.Uint16(b[1:])), false, 3
	case 0xfd:
		if len(b) < 4 {
			return 0, false, 0
		}
		return uint64(b[1]) | uint64(b[2])<<8 | uint64(b[3])<<16, false, 4
	case 0xfe:
		if len(b) < 9 {
			return 0, false, 0
		}
		return binary.LittleEndian.Uint64(b[1:]), false, 9
	}
	return uint64(b[0]), false, 1
}

// readLenencString reads a length-encoded string from the front of b. ok is
// false when b is too short to hold it.
func readLenencString(b []byte) (s []byte, null bool, n int, ok bool) {
	length, null, n := readLenenc(b)
	if n == 0 {
		return nil, false, 0, false
	}
	if null {
		return nil, true, n, true
	}
	if length > uint64(len(b)-n) {
		return nil, false, 0, false
	}
	end := n + int(length)
	return b[n:end:end], false, end, true
}

func appendLenenc(b []byte, v uint64) []byte {
	switch {
	case v < 0xfb:
		return append(b, byte(v))
	case v <= 0xffff:
		return append(b, 0xfc, byte(v), byte(v>>8))
	case v <= 0xffffff:
		return append(b, 0xfd, byte(v), byte(v>>8), byte(v>>16))
	}
	b = append(b, 0xfe)
	return binary.LittleEndian.AppendUint64(b, v)
}

func appendLenencString(b []byte, s string) []byte {
	return append(appendLenenc(b, uint64(len(s))), s...)
}

func appendLenencBytes(b []byte, s []byte) []byte {
	return append(appendLenenc(b, uint64(len(s))), s...)
}
