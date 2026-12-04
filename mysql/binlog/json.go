// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import (
	"encoding/base64"
	"encoding/binary"
	"math"
	"strconv"
	"unicode/utf8"
)

// MySQL's binary JSON value types.
const (
	jsonSmallObject = 0x00
	jsonLargeObject = 0x01
	jsonSmallArray  = 0x02
	jsonLargeArray  = 0x03
	jsonLiteral     = 0x04
	jsonInt16       = 0x05
	jsonUint16      = 0x06
	jsonInt32       = 0x07
	jsonUint32      = 0x08
	jsonInt64       = 0x09
	jsonUint64      = 0x0a
	jsonDouble      = 0x0b
	jsonString      = 0x0c
	jsonOpaque      = 0x0f
)

// maxJSONDepth bounds the nesting a hostile value can make the decoder
// recurse through; MySQL itself refuses more than 100.
const maxJSONDepth = 150

// jsonText turns a JSON column's binary value into JSON text. An empty value
// is JSON null, which is how the server logs a JSON column set to it by some
// statements.
func jsonText(b []byte) (string, error) {
	if len(b) == 0 {
		return "null", nil
	}
	j := jsonWriter{limit: max(1<<20, 32*len(b))}
	out, ok := j.appendJSON(nil, b[0], b[1:], 0)
	if !ok {
		return "", ErrMalformed
	}
	return string(out), nil
}

// jsonWriter bounds the text a value turns into. A server writes every
// value once, but a hostile one could point many entries at one subtree and
// make a small value expand without end.
type jsonWriter struct{ limit int }

func (j *jsonWriter) appendJSON(out []byte, kind byte, b []byte, depth int) ([]byte, bool) {
	if depth > maxJSONDepth || len(out) > j.limit {
		return nil, false
	}
	switch kind {
	case jsonSmallObject, jsonLargeObject, jsonSmallArray, jsonLargeArray:
		return j.appendJSONContainer(out, kind, b, depth)
	case jsonLiteral:
		if len(b) < 1 {
			return nil, false
		}
		switch b[0] {
		case 0:
			return append(out, "null"...), true
		case 1:
			return append(out, "true"...), true
		case 2:
			return append(out, "false"...), true
		}
		return nil, false
	case jsonInt16:
		if len(b) < 2 {
			return nil, false
		}
		return strconv.AppendInt(out, int64(int16(binary.LittleEndian.Uint16(b))), 10), true
	case jsonUint16:
		if len(b) < 2 {
			return nil, false
		}
		return strconv.AppendUint(out, uint64(binary.LittleEndian.Uint16(b)), 10), true
	case jsonInt32:
		if len(b) < 4 {
			return nil, false
		}
		return strconv.AppendInt(out, int64(int32(binary.LittleEndian.Uint32(b))), 10), true
	case jsonUint32:
		if len(b) < 4 {
			return nil, false
		}
		return strconv.AppendUint(out, uint64(binary.LittleEndian.Uint32(b)), 10), true
	case jsonInt64:
		if len(b) < 8 {
			return nil, false
		}
		return strconv.AppendInt(out, int64(binary.LittleEndian.Uint64(b)), 10), true
	case jsonUint64:
		if len(b) < 8 {
			return nil, false
		}
		return strconv.AppendUint(out, binary.LittleEndian.Uint64(b), 10), true
	case jsonDouble:
		if len(b) < 8 {
			return nil, false
		}
		f := math.Float64frombits(binary.LittleEndian.Uint64(b))
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, false
		}
		out = strconv.AppendFloat(out, f, 'g', -1, 64)
		return out, true
	case jsonString:
		s, ok := jsonVarString(b)
		if !ok {
			return nil, false
		}
		return appendJSONString(out, s), true
	case jsonOpaque:
		return appendJSONOpaque(out, b)
	}
	return nil, false
}

// jsonVarLength reads a length of 7 bits a byte, low bits first, the top bit
// saying another byte follows.
func jsonVarLength(b []byte) (n uint64, size int, ok bool) {
	for i := 0; i < 5 && i < len(b); i++ {
		n |= uint64(b[i]&0x7f) << (7 * i)
		if b[i]&0x80 == 0 {
			return n, i + 1, true
		}
	}
	return 0, 0, false
}

func jsonVarString(b []byte) ([]byte, bool) {
	n, size, ok := jsonVarLength(b)
	if !ok || n > uint64(len(b)-size) {
		return nil, false
	}
	return b[size : size+int(n)], true
}

func (j *jsonWriter) appendJSONContainer(out []byte, kind byte, b []byte, depth int) ([]byte, bool) {
	large := kind == jsonLargeObject || kind == jsonLargeArray
	object := kind == jsonSmallObject || kind == jsonLargeObject
	word := 2
	if large {
		word = 4
	}
	read := func(at int) (int, bool) {
		if at < 0 || at+word > len(b) {
			return 0, false
		}
		return int(leUint(b[at : at+word])), true
	}
	count, ok1 := read(0)
	size, ok2 := read(word)
	if !ok1 || !ok2 || size > len(b) {
		return nil, false
	}
	b = b[:size]
	header := 2 * word
	keyEntry, valueEntry := word+2, 1+word
	if object {
		if header+count*(keyEntry+valueEntry) > len(b) {
			return nil, false
		}
		out = append(out, '{')
	} else {
		if header+count*valueEntry > len(b) {
			return nil, false
		}
		out = append(out, '[')
	}
	values := header
	if object {
		values += count * keyEntry
	}
	for i := range count {
		if i > 0 {
			out = append(out, ", "...)
		}
		if object {
			at := header + i*keyEntry
			offset, _ := read(at)
			length := int(binary.LittleEndian.Uint16(b[at+word:]))
			if offset+length > len(b) {
				return nil, false
			}
			out = appendJSONString(out, b[offset:offset+length])
			out = append(out, ": "...)
		}
		at := values + i*valueEntry
		t := b[at]
		var ok bool
		if inlined(t, large) {
			out, ok = j.appendJSON(out, t, b[at+1:at+1+word], depth+1)
		} else {
			offset, _ := read(at + 1)
			if offset >= len(b) {
				return nil, false
			}
			out, ok = j.appendJSON(out, t, b[offset:], depth+1)
		}
		if !ok {
			return nil, false
		}
	}
	if object {
		return append(out, '}'), true
	}
	return append(out, ']'), true
}

// inlined reports whether a value of type t sits in its entry rather than at
// an offset.
func inlined(t byte, large bool) bool {
	switch t {
	case jsonLiteral, jsonInt16, jsonUint16:
		return true
	case jsonInt32, jsonUint32:
		return large
	}
	return false
}

// appendJSONOpaque appends a value of a MySQL type JSON has no form for: a
// DECIMAL as a number, a temporal as a string, anything else as MySQL prints
// it, base64 behind its type.
func appendJSONOpaque(out []byte, b []byte) ([]byte, bool) {
	if len(b) < 1 {
		return nil, false
	}
	t := ColumnType(b[0])
	data, ok := jsonVarString(b[1:])
	if !ok {
		return nil, false
	}
	switch t {
	case TypeNewDecimal:
		if len(data) < 2 {
			return nil, false
		}
		v, n, _ := decimal(data[2:], int(data[0]), int(data[1]))
		if n < 0 {
			return nil, false
		}
		return append(out, v.(string)...), true
	case TypeDate, TypeDateTime, TypeTimestamp, TypeTime:
		if len(data) < 8 {
			return nil, false
		}
		packed := int64(binary.LittleEndian.Uint64(data))
		var s string
		if t == TypeTime {
			s = formatPackedTime(packed, 6)
			s = trimFraction(s)
		} else {
			s = formatPackedDateTime(packed, t == TypeDate)
		}
		return appendJSONString(out, []byte(s)), true
	}
	s := "base64:type" + strconv.Itoa(int(t)) + ":" + base64.StdEncoding.EncodeToString(data)
	return appendJSONString(out, []byte(s)), true
}

// trimFraction drops a fraction of zeros.
func trimFraction(s string) string {
	if n := len(s); n > 7 && s[n-7:] == ".000000" {
		return s[:n-7]
	}
	return s
}

const hexDigits = "0123456789abcdef"

// appendJSONString appends s quoted as a JSON string.
func appendJSONString(out []byte, s []byte) []byte {
	out = append(out, '"')
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			switch {
			case c == '"' || c == '\\':
				out = append(out, '\\', c)
			case c == '\n':
				out = append(out, '\\', 'n')
			case c == '\r':
				out = append(out, '\\', 'r')
			case c == '\t':
				out = append(out, '\\', 't')
			case c < 0x20:
				out = append(out, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&15])
			default:
				out = append(out, c)
			}
			i++
			continue
		}
		r, size := utf8.DecodeRune(s[i:])
		if r == utf8.RuneError && size == 1 {
			out = append(out, "\\ufffd"...)
		} else {
			out = append(out, s[i:i+size]...)
		}
		i += size
	}
	return append(out, '"')
}
