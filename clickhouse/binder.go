// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// binder turns a statement's arguments into query parameters, which the
// server substitutes and parses itself: a ? becomes {p1:Type}, the type
// that of the argument, and its value goes as text in the parameters
// section of the Query packet, never into the SQL. A number or a bool, which
// cannot carry SQL, goes in place of its ? as a literal instead.
type binder struct {
	params []byte
	text   []byte
	// The last rewrite: the SQL it was of, what replaced its placeholders,
	// and the rewritten SQL, which a statement run again with the same
	// replacements reuses.
	lastSQL   string
	lastTypes []string
	lastQuery string
	types     []string
}

// noParams is the parameters section of a query without any: the empty
// name that ends the list.
var noParams = []byte{0}

var errNoParameters = errors.New("clickhouse: the server is too old for query parameters, which arguments need")

func (b *binder) bind(sql string, args []any, supported bool) (string, []byte, error) {
	if len(args) == 0 {
		return sql, noParams, nil
	}
	if !supported {
		return "", nil, errNoParameters
	}
	named := 0
	for _, a := range args {
		if _, ok := a.(NamedArg); ok {
			named++
		}
	}
	switch named {
	case len(args):
		params, err := b.named(args)
		return sql, params, err
	case 0:
		return b.positional(sql, args)
	}
	return "", nil, errors.New("clickhouse: arguments are either all positional or all named")
}

func (b *binder) named(args []any) ([]byte, error) {
	p := b.params[:0]
	for _, a := range args {
		n := a.(NamedArg)
		b.text = b.text[:0]
		var typ string
		typ, b.text = appendParamText(b.text, n.Value)
		if typ == "" {
			// A value with no text used to be bound as the empty string.
			return nil, fmt.Errorf("clickhouse: argument %q: %w", n.Name, unsupportedArg(n.Value))
		}
		p = appendParam(p, n.Name, b.text)
	}
	b.params = appendString(p, "")
	return b.params, nil
}

func (b *binder) positional(sql string, args []any) (string, []byte, error) {
	p := b.params[:0]
	b.types = b.types[:0]
	var name [24]byte
	for i, a := range args {
		var typ string
		b.text = b.text[:0]
		typ, b.text = appendParamText(b.text, a)
		if typ == "" {
			return "", nil, fmt.Errorf("clickhouse: argument %d: %w", i+1, unsupportedArg(a))
		}
		if inlined(typ) {
			// A number or a bool is SQL of its own, which carries
			// nothing but itself: it goes in place, sparing the server
			// the substitution, as a negative in parentheses, so that
			// "1-?" cannot become a comment.
			if b.text[0] == '-' {
				b.types = append(b.types, "("+string(b.text)+")")
			} else {
				b.types = append(b.types, string(b.text))
			}
			continue
		}
		pn := strconv.AppendInt(append(name[:0], 'p'), int64(i+1), 10)
		b.types = append(b.types, "{"+string(pn)+":"+typ+"}")
		p = appendParam(p, string(pn), b.text)
	}
	b.params = appendString(p, "")
	if sql == b.lastSQL && equalStrings(b.types, b.lastTypes) {
		return b.lastQuery, b.params, nil
	}
	query, err := rewritePlaceholders(sql, b.types)
	if err != nil {
		return "", nil, err
	}
	b.lastSQL, b.lastQuery = sql, query
	b.lastTypes = append(b.lastTypes[:0], b.types...)
	return query, b.params, nil
}

// inlined reports whether an argument of type typ goes into the SQL as a
// literal rather than as a parameter: the numbers and bools, whose text,
// strconv's, is digits, a sign, a point, an exponent, nan, inf, true or
// false, and nothing else.
func inlined(typ string) bool {
	switch typ {
	case "Int64", "UInt64", "Float64", "Bool":
		return true
	}
	return false
}

func unsupportedArg(a any) error {
	if v, ok := a.(driver.Valuer); ok {
		if _, err := v.Value(); err != nil {
			return err
		}
	}
	return fmt.Errorf("a %T cannot be a query parameter", a)
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// appendParam appends a parameter as the server reads it: a custom setting
// whose value is a quoted string, the parameter's text.
func appendParam(b []byte, name string, text []byte) []byte {
	b = appendString(b, name)
	b = appendUvarint(b, settingFlagCustom)
	n := 2 + len(text)
	for _, c := range text {
		if c == '\\' || c == '\'' {
			n++
		}
	}
	b = appendUvarint(b, uint64(n))
	b = append(b, '\'')
	for _, c := range text {
		if c == '\\' || c == '\'' {
			b = append(b, '\\')
		}
		b = append(b, c)
	}
	return append(b, '\'')
}

// rewritePlaceholders replaces each ? outside quotes and comments with its
// replacement, {pN:Type} or a literal.
func rewritePlaceholders(sql string, types []string) (string, error) {
	var out strings.Builder
	out.Grow(len(sql) + 16*len(types))
	n := 0
	for i := 0; i < len(sql); i++ {
		switch c := sql[i]; c {
		case '\'', '"', '`':
			end := skipLiteral(sql, i, c)
			out.WriteString(sql[i:end])
			i = end - 1
		case '-':
			if i+1 < len(sql) && sql[i+1] == '-' {
				end := strings.IndexByte(sql[i:], '\n')
				if end < 0 {
					end = len(sql) - i
				}
				out.WriteString(sql[i : i+end])
				i += end - 1
				continue
			}
			out.WriteByte(c)
		case '/':
			if i+1 < len(sql) && sql[i+1] == '*' {
				end := strings.Index(sql[i+2:], "*/")
				if end < 0 {
					out.WriteString(sql[i:])
					i = len(sql)
					continue
				}
				out.WriteString(sql[i : i+end+4])
				i += end + 3
				continue
			}
			out.WriteByte(c)
		case '?':
			if n >= len(types) {
				return "", fmt.Errorf("clickhouse: the statement has more ? placeholders than the %d arguments", len(types))
			}
			out.WriteString(types[n])
			n++
		default:
			out.WriteByte(c)
		}
	}
	if n != len(types) {
		return "", fmt.Errorf("clickhouse: %d arguments for %d ? placeholders", len(types), n)
	}
	return out.String(), nil
}

// skipLiteral returns the index after the quoted literal or identifier
// opened at i, whose quote doubled or backslashed stands for itself.
func skipLiteral(s string, i int, q byte) int {
	for j := i + 1; j < len(s); j++ {
		switch s[j] {
		case '\\':
			j++
		case q:
			if j+1 < len(s) && s[j+1] == q {
				j++
				continue
			}
			return j + 1
		}
	}
	return len(s)
}
