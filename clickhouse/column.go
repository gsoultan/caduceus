// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"reflect"
)

// column decodes one column of a block. A block is read whole before its
// rows are served, so a column notes only where its values lie, as offsets
// from the block's start, and decodes a value when it is scanned.
type column interface {
	// prefix reads the column's serialization state, which comes before the
	// data of every column of the block.
	prefix(c *Conn) error
	// read reads the data of rows values.
	read(c *Conn, rows int) error
	// isNull reports whether value i is NULL. b is the block.
	isNull(b []byte, i int) bool
	// scan writes value i, which is not NULL, into dest, reporting false
	// if dest is not a type it writes itself.
	scan(b []byte, i int, dest any) (bool, error)
	// value is value i, not NULL, as its natural Go type.
	value(b []byte, i int) any
	// scanType is the type value returns.
	scanType() reflect.Type
}

// typeAliases are the types the server names but sends as another.
var typeAliases = map[string]string{
	"Point":           "Tuple(Float64, Float64)",
	"Ring":            "Array(Tuple(Float64, Float64))",
	"LineString":      "Array(Tuple(Float64, Float64))",
	"Polygon":         "Array(Array(Tuple(Float64, Float64)))",
	"MultiLineString": "Array(Array(Tuple(Float64, Float64)))",
	"MultiPolygon":    "Array(Array(Array(Tuple(Float64, Float64))))",
}

// newColumn returns the decoder of a column of type t.
func newColumn(c *Conn, t *typeInfo) (column, error) {
	if alias, ok := typeAliases[t.base]; ok && len(t.args) == 0 {
		at, err := parseType(alias)
		if err != nil {
			return nil, err
		}
		t = at
	}
	switch t.base {
	case "String":
		return &stringColumn{}, nil
	case "Nullable":
		inner, err := elemColumn(c, t, 0)
		if err != nil {
			return nil, err
		}
		return &nullableColumn{inner: inner}, nil
	case "LowCardinality":
		return newLowCardinality(c, t)
	case "Array":
		inner, err := elemColumn(c, t, 0)
		if err != nil {
			return nil, err
		}
		return &arrayColumn{inner: inner}, nil
	case "Map":
		if len(t.elems) != 2 {
			return nil, fmt.Errorf("clickhouse: type %q is malformed", t.text)
		}
		keys, err := elemColumn(c, t, 0)
		if err != nil {
			return nil, err
		}
		values, err := elemColumn(c, t, 1)
		if err != nil {
			return nil, err
		}
		return &mapColumn{keys: keys, values: values}, nil
	case "Tuple", "Nested":
		elems := make([]column, len(t.elems))
		for i := range t.elems {
			e, err := elemColumn(c, t, i)
			if err != nil {
				return nil, err
			}
			elems[i] = e
		}
		if t.base == "Nested" {
			return &arrayColumn{inner: &tupleColumn{elems: elems, names: t.names}}, nil
		}
		return &tupleColumn{elems: elems, names: t.names}, nil
	case "SimpleAggregateFunction":
		return elemColumn(c, t, 0)
	case "Variant":
		elems := make([]column, len(t.elems))
		for i := range t.elems {
			e, err := elemColumn(c, t, i)
			if err != nil {
				return nil, err
			}
			elems[i] = e
		}
		return &variantColumn{elems: elems}, nil
	case "Dynamic":
		return &dynamicColumn{}, nil
	case "JSON":
		return &jsonColumn{}, nil
	}
	return newFixed(c, t)
}

func elemColumn(c *Conn, t *typeInfo, i int) (column, error) {
	if i >= len(t.elems) {
		return nil, fmt.Errorf("clickhouse: type %q is malformed", t.text)
	}
	return newColumn(c, t.elems[i])
}
