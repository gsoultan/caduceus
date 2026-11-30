// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"
)

// decodeUTF16 reads UTF-16LE, as nvarchar and every string of the protocol
// is. ASCII, the common case, is narrowed byte by byte without a rune slice.
func decodeUTF16(b []byte) string {
	n := len(b) / 2
	if n == 0 {
		return ""
	}
	out := make([]byte, 0, n)
	for i := 0; i < n; i++ {
		u := binary.LittleEndian.Uint16(b[2*i:])
		if u >= 0x80 {
			return string(appendUTF16(out, b[2*i:]))
		}
		out = append(out, byte(u))
	}
	return unsafe.String(unsafe.SliceData(out), len(out))
}

// appendUTF16 appends b, UTF-16LE, to out as UTF-8.
func appendUTF16(out, b []byte) []byte {
	for i := 0; i+1 < len(b); i += 2 {
		u := rune(binary.LittleEndian.Uint16(b[i:]))
		switch {
		case u < 0x80:
			out = append(out, byte(u))
		case utf16.IsSurrogate(u) && i+3 < len(b):
			r := utf16.DecodeRune(u, rune(binary.LittleEndian.Uint16(b[i+2:])))
			if r != utf8.RuneError {
				i += 2
			}
			out = utf8.AppendRune(out, r)
		default:
			out = utf8.AppendRune(out, u)
		}
	}
	return out
}

// appendUCS2 appends s as UTF-16LE.
func appendUCS2(b []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return appendUCS2Runes(b, s[i:])
		}
		b = append(b, s[i], 0)
	}
	return b
}

func appendUCS2Runes(b []byte, s string) []byte {
	for _, r := range s {
		if r >= 0x10000 {
			r1, r2 := utf16.EncodeRune(r)
			b = binary.LittleEndian.AppendUint16(b, uint16(r1))
			b = binary.LittleEndian.AppendUint16(b, uint16(r2))
			continue
		}
		b = binary.LittleEndian.AppendUint16(b, uint16(r))
	}
	return b
}

// ucs2Len is the length of s in UTF-16 code units.
func ucs2Len(s string) int {
	n := 0
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			for _, r := range s[i:] {
				n++
				if r >= 0x10000 {
					n++
				}
			}
			return n
		}
		n++
	}
	return n
}
