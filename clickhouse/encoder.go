// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import "fmt"

// encoder encodes one column of a block an INSERT sends, a value at a time.
type encoder interface {
	// append adds a value, or reports why it cannot, leaving the column as
	// it was.
	append(v any) error
	// appendZero adds the type's zero value, which a NULL holds.
	appendZero()
	rows() int
	// truncate drops every value after the first n.
	truncate(n int)
	// prefix appends the column's serialization state, and data its values.
	prefix(b []byte) []byte
	data(b []byte) []byte
}

// newEncoder returns the encoder of a column of type t.
func newEncoder(c *Conn, t *typeInfo) (encoder, error) {
	if alias, ok := typeAliases[t.base]; ok && len(t.args) == 0 {
		at, err := parseType(alias)
		if err != nil {
			return nil, err
		}
		t = at
	}
	elem := func(i int) (encoder, error) {
		if i >= len(t.elems) {
			return nil, fmt.Errorf("clickhouse: type %q is malformed", t.text)
		}
		if b := t.elems[i].base; b == "Dynamic" || b == "JSON" {
			// They are sent as another type, which only a column's own
			// type can name.
			return nil, fmt.Errorf("clickhouse: a batch cannot insert %s inside %s; insert it with INSERT ... SELECT", b, t.text)
		}
		return newEncoder(c, t.elems[i])
	}
	switch t.base {
	case "String":
		return &stringEncoder{}, nil
	case "Nullable":
		inner, err := elem(0)
		if err != nil {
			return nil, err
		}
		return &nullableEncoder{inner: inner}, nil
	case "LowCardinality":
		return newLowCardinalityEncoder(c, t)
	case "Array":
		inner, err := elem(0)
		if err != nil {
			return nil, err
		}
		return &arrayEncoder{inner: inner}, nil
	case "Map":
		keys, err := elem(0)
		if err != nil {
			return nil, err
		}
		values, err := elem(1)
		if err != nil {
			return nil, err
		}
		return &mapEncoder{keys: keys, values: values}, nil
	case "Tuple":
		elems := make([]encoder, len(t.elems))
		for i := range elems {
			e, err := elem(i)
			if err != nil {
				return nil, err
			}
			elems[i] = e
		}
		return &tupleEncoder{elems: elems}, nil
	case "SimpleAggregateFunction":
		return elem(0)
	case "Variant":
		return newVariantEncoder(c, t)
	case "Dynamic":
		return &dynamicEncoder{c: c}, nil
	case "JSON":
		return &jsonEncoder{}, nil
	}
	col, err := newFixed(c, t)
	if err != nil {
		return nil, err
	}
	return &fixedEncoder{fixedColumn: *col.(*fixedColumn)}, nil
}
