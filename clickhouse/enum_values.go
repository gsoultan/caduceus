// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"strconv"
	"strings"
)

// enumValues are an enum's names by value, and values by name.
type enumValues struct {
	names  map[int64]string
	values map[string]int64
}

// parseEnum parses an enum's arguments, each "'name' = value".
func parseEnum(args []string) (*enumValues, error) {
	e := &enumValues{names: make(map[int64]string, len(args)), values: make(map[string]int64, len(args))}
	for _, a := range args {
		eq := strings.LastIndexByte(a, '=')
		if eq < 0 {
			return nil, fmt.Errorf("clickhouse: enum element %q is malformed", a)
		}
		quoted := strings.TrimSpace(a[:eq])
		if len(quoted) < 2 || quoted[0] != '\'' || quoted[len(quoted)-1] != '\'' {
			return nil, fmt.Errorf("clickhouse: enum element %q is malformed", a)
		}
		name := unescapeQuoted(quoted[1 : len(quoted)-1])
		v, err := strconv.ParseInt(strings.TrimSpace(a[eq+1:]), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("clickhouse: enum element %q is malformed", a)
		}
		e.names[v] = name
		e.values[name] = v
	}
	return e, nil
}

func (e *enumValues) name(v int64) string {
	if name, ok := e.names[v]; ok {
		return name
	}
	return strconv.FormatInt(v, 10)
}

// unescapeQuoted undoes the backslash escapes of a quoted string's inside.
func unescapeQuoted(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			switch s[i] {
			case 'n':
				b.WriteByte('\n')
				continue
			case 't':
				b.WriteByte('\t')
				continue
			case 'r':
				b.WriteByte('\r')
				continue
			case '0':
				b.WriteByte(0)
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
