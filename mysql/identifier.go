// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"encoding/hex"
	"strings"
	"unicode/utf8"
)

// QuoteIdentifier quotes a name for SQL with backticks, doubling any backtick
// inside it. It quotes one name: QuoteIdentifier("app.users") names a table
// called "app.users", so a schema-qualified name is quoted part by part.
func QuoteIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// QuoteLiteral quotes a string for SQL as a literal. A value belongs in an
// argument; this is for the rare statement that takes none, such as a SET.
//
// A quote is doubled rather than backslash-escaped, so the literal cannot end
// early whether or not the session's sql_mode has NO_BACKSLASH_ESCAPES; under
// that mode the escapes of backslashes and control characters read as written.
//
// A string with any byte outside ASCII is written in hex instead, as
// _utf8mb4 X'…': under a connection character set such as GBK, SJIS or Big5,
// a byte of it could take the backslash of an escape as the second half of a
// character, and the backslash left over would escape the closing quote.
// A string that is not valid UTF-8 goes as _binary, its bytes as they are.
func QuoteLiteral(s string) string {
	if !ascii(s) {
		set := "_utf8mb4"
		if !utf8.ValidString(s) {
			set = "_binary"
		}
		return set + " X'" + hex.EncodeToString([]byte(s)) + "'"
	}
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('\'')
	for i := range len(s) {
		switch ch := s[i]; ch {
		case 0:
			b.WriteString("\\0")
		case '\n':
			b.WriteString("\\n")
		case '\r':
			b.WriteString("\\r")
		case 0x1a:
			b.WriteString("\\Z")
		case '\'':
			b.WriteString("''")
		case '\\':
			b.WriteString("\\\\")
		default:
			b.WriteByte(ch)
		}
	}
	b.WriteByte('\'')
	return b.String()
}

// ascii reports whether s has no byte outside ASCII, which no character set
// MySQL allows for a connection reads as part of a multibyte character.
func ascii(s string) bool {
	for i := range len(s) {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}
