// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"reflect"
)

// tupleEncoder encodes a Tuple column: each element a column of its own.
type tupleEncoder struct {
	elems []encoder
}

func (e *tupleEncoder) rows() int {
	if len(e.elems) == 0 {
		return 0
	}
	return e.elems[0].rows()
}

func (e *tupleEncoder) truncate(n int) {
	for _, el := range e.elems {
		el.truncate(n)
	}
}

func (e *tupleEncoder) prefix(b []byte) []byte {
	for _, el := range e.elems {
		b = el.prefix(b)
	}
	return b
}

func (e *tupleEncoder) data(b []byte) []byte {
	for _, el := range e.elems {
		b = el.data(b)
	}
	return b
}

func (e *tupleEncoder) appendZero() {
	for _, el := range e.elems {
		el.appendZero()
	}
}

// append takes a []any, or a slice or struct of as many elements.
func (e *tupleEncoder) append(v any) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Pointer && !rv.IsNil() {
		rv = rv.Elem()
	}
	var n int
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		n = rv.Len()
	case reflect.Struct:
		n = rv.NumField()
	default:
		return convertError(v, "a tuple")
	}
	if n != len(e.elems) {
		return fmt.Errorf("clickhouse: %d elements for a tuple of %d", n, len(e.elems))
	}
	start := e.rows()
	for i, el := range e.elems {
		var x reflect.Value
		if rv.Kind() == reflect.Struct {
			x = rv.Field(i)
		} else {
			x = rv.Index(i)
		}
		if !x.CanInterface() {
			e.truncate(start)
			return fmt.Errorf("clickhouse: field %d of %s is not exported", i, rv.Type())
		}
		if err := el.append(x.Interface()); err != nil {
			e.truncate(start)
			return fmt.Errorf("element %d: %w", i, err)
		}
	}
	return nil
}
