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
// The result is allocated once, whatever the text: a short string is
// narrowed on the stack first, so one that turns out not to be ASCII does
// not pay for a buffer it then outgrows.
func decodeUTF16(b []byte) string {
	n := len(b) / 2
	if n == 0 {
		return ""
	}
	b = b[:2*n]
	if n <= shortUTF16 {
		var buf [shortUTF16]byte
		i := narrowASCII(buf[:n], b)
		if i == n {
			return string(buf[:n])
		}
		return decodeUTF16Slow(buf[:i], b[2*i:])
	}
	out := make([]byte, n)
	i := narrowASCII(out, b)
	if i == n {
		return unsafe.String(unsafe.SliceData(out), n)
	}
	return decodeUTF16Slow(out[:i], b[2*i:])
}

// shortUTF16 is the most code units decodeUTF16 narrows on the stack.
const shortUTF16 = 64

// narrowASCII narrows the code units of b into out, len(out) of them, for as
// long as they are ASCII, and returns how many it narrowed.
func narrowASCII(out, b []byte) int {
	n := len(out)
	// Four code units at a time: a word with no bit above 0x7f in any unit
	// is four ASCII characters.
	i := 0
	for ; i+4 <= n; i += 4 {
		v := binary.LittleEndian.Uint64(b[2*i:])
		if v&0xff80ff80ff80ff80 != 0 {
			break
		}
		o := out[i : i+4 : i+4]
		o[0], o[1], o[2], o[3] = byte(v), byte(v>>16), byte(v>>32), byte(v>>48)
	}
	for ; i < n; i++ {
		u := binary.LittleEndian.Uint16(b[2*i:])
		if u >= 0x80 {
			return i
		}
		out[i] = byte(u)
	}
	return n
}

// decodeUTF16Slow decodes b, which is not all ASCII, after the ASCII prefix
// already narrowed into ascii. It allocates the result once, at the size it
// comes to.
func decodeUTF16Slow(ascii, b []byte) string {
	size := len(ascii)
	for i := 0; i+1 < len(b); i += 2 {
		u := rune(binary.LittleEndian.Uint16(b[i:]))
		switch {
		case u < 0x80:
			size++
		case u < 0x800:
			size += 2
		case utf16.IsSurrogate(u) && i+3 < len(b):
			if r := utf16.DecodeRune(u, rune(binary.LittleEndian.Uint16(b[i+2:]))); r != utf8.RuneError {
				size += 4
				i += 2
				continue
			}
			size += 3
		default:
			size += 3
		}
	}
	out := appendUTF16(append(make([]byte, 0, size), ascii...), b)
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
