// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"strings"
)

// typeInfo is a column type, parsed: "Array(Nullable(String))" is Array
// with one element, Nullable, with one element, String.
type typeInfo struct {
	// text is the type as the server wrote it.
	text string
	// base is the name before the parenthesis.
	base string
	// args are the arguments in the parenthesis, unparsed.
	args []string
	// elems are the arguments parsed as types, for the types whose
	// arguments are types; names are a named tuple's field names.
	elems []*typeInfo
	names []string
}

// maxTypeDepth bounds the nesting of a type, which a hostile server could
// otherwise make the parser recurse on without end.
const maxTypeDepth = 32

func parseType(text string) (*typeInfo, error) { return parseTypeDepth(text, 0) }

func parseTypeDepth(text string, depth int) (*typeInfo, error) {
	if depth > maxTypeDepth {
		return nil, fmt.Errorf("clickhouse: type %.64q nests too deep", text)
	}
	text = strings.TrimSpace(text)
	t := &typeInfo{text: text, base: text}
	open := strings.IndexByte(text, '(')
	if open < 0 {
		return t, nil
	}
	if !strings.HasSuffix(text, ")") {
		return nil, fmt.Errorf("clickhouse: type %q is malformed", text)
	}
	t.base = strings.TrimSpace(text[:open])
	args, err := splitArgs(text[open+1 : len(text)-1])
	if err != nil {
		return nil, fmt.Errorf("clickhouse: type %q: %w", text, err)
	}
	t.args = args
	switch t.base {
	case "Nullable", "LowCardinality", "Array", "Map", "Variant":
		for _, a := range args {
			e, err := parseTypeDepth(a, depth+1)
			if err != nil {
				return nil, err
			}
			t.elems = append(t.elems, e)
		}
	case "Tuple", "Nested":
		for _, a := range args {
			name, typ := splitTupleField(a)
			e, err := parseTypeDepth(typ, depth+1)
			if err != nil {
				return nil, err
			}
			t.elems = append(t.elems, e)
			t.names = append(t.names, name)
		}
	case "SimpleAggregateFunction":
		if len(args) < 2 {
			return nil, fmt.Errorf("clickhouse: type %q is malformed", text)
		}
		e, err := parseTypeDepth(args[len(args)-1], depth+1)
		if err != nil {
			return nil, err
		}
		t.elems = append(t.elems, e)
	}
	return t, nil
}

// splitArgs splits a type's arguments at the commas outside parentheses and
// quotes.
func splitArgs(s string) ([]string, error) {
	var args []string
	depth, start := 0, 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return nil, fmt.Errorf("unbalanced parentheses")
			}
		case '\'', '`', '"':
			end, err := skipQuoted(s, i)
			if err != nil {
				return nil, err
			}
			i = end
		case ',':
			if depth == 0 {
				args = append(args, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	if depth != 0 {
		return nil, fmt.Errorf("unbalanced parentheses")
	}
	return append(args, strings.TrimSpace(s[start:])), nil
}

// skipQuoted returns the index of the quote that closes the one at i.
func skipQuoted(s string, i int) (int, error) {
	q := s[i]
	for j := i + 1; j < len(s); j++ {
		switch s[j] {
		case '\\':
			j++
		case q:
			return j, nil
		}
	}
	return 0, fmt.Errorf("unterminated quote")
}

// splitTupleField splits "name Type" into its name and type; an unnamed
// field is all type.
func splitTupleField(s string) (name, typ string) {
	if s != "" && (s[0] == '`' || s[0] == '"') {
		if end, err := skipQuoted(s, 0); err == nil {
			return unquoteIdentifier(s[:end+1]), strings.TrimSpace(s[end+1:])
		}
	}
	space := strings.IndexByte(s, ' ')
	paren := strings.IndexByte(s, '(')
	if space < 0 || (paren >= 0 && paren < space) {
		return "", s
	}
	return s[:space], strings.TrimSpace(s[space+1:])
}

func unquoteIdentifier(s string) string {
	inner := s[1 : len(s)-1]
	if !strings.ContainsRune(inner, '\\') {
		return strings.ReplaceAll(inner, string(s[0])+string(s[0]), string(s[0]))
	}
	var b strings.Builder
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\\' && i+1 < len(inner) {
			i++
		}
		b.WriteByte(inner[i])
	}
	return b.String()
}
