// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import "strings"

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
func QuoteLiteral(s string) string {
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
