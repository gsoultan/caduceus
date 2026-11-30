// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"reflect"
)

// tupleColumn is a Tuple column: each element a column of its own, one after
// the other.
type tupleColumn struct {
	notNull
	elems []column
	names []string
}

func (col *tupleColumn) prefix(c *Conn) error {
	for _, e := range col.elems {
		if err := e.prefix(c); err != nil {
			return err
		}
	}
	return nil
}

func (col *tupleColumn) read(c *Conn, rows int) error {
	for _, e := range col.elems {
		if err := e.read(c, rows); err != nil {
			return err
		}
	}
	return nil
}

// scan writes a tuple into a []any, or a struct of as many fields, which
// take the elements in order.
func (col *tupleColumn) scan(b []byte, i int, dest any) (bool, error) {
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return false, nil
	}
	target := rv.Elem()
	switch {
	case target.Kind() == reflect.Slice && target.Type().Elem() == typeAny:
		target.Set(reflect.ValueOf(col.value(b, i)))
		return true, nil
	case target.Kind() == reflect.Struct && target.NumField() == len(col.elems):
		for j, e := range col.elems {
			f := target.Field(j)
			if !f.CanSet() {
				return true, fmt.Errorf("field %d of %s is not exported", j, target.Type())
			}
			if err := scanInto(e, b, i, f.Addr().Interface()); err != nil {
				return true, fmt.Errorf("element %d: %w", j, err)
			}
		}
		return true, nil
	}
	return false, nil
}

func (col *tupleColumn) value(b []byte, i int) any {
	out := make([]any, len(col.elems))
	for j, e := range col.elems {
		if !e.isNull(b, i) {
			out[j] = e.value(b, i)
		}
	}
	return out
}

func (col *tupleColumn) scanType() reflect.Type { return reflect.TypeFor[[]any]() }
