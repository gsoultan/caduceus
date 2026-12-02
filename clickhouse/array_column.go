// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"reflect"
)

// arrayColumn is an Array column: the offsets, then every value's elements
// in one column.
type arrayColumn struct {
	notNull
	offsets
	inner column
}

func (col *arrayColumn) prefix(c *Conn) error { return col.inner.prefix(c) }

func (col *arrayColumn) read(c *Conn, rows int) error {
	total, err := col.offsets.read(c, rows)
	if err != nil {
		return err
	}
	return col.inner.read(c, total)
}

func (col *arrayColumn) scan(b []byte, i int, dest any) (bool, error) {
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Slice {
		return false, nil
	}
	from, to := col.bounds(b, i)
	slice := rv.Elem()
	if slice.Type().Elem() == typeAny {
		slice.Set(reflect.ValueOf(col.anys(b, from, to)))
		return true, nil
	}
	out := reflect.MakeSlice(slice.Type(), to-from, to-from)
	for j := range to - from {
		if err := scanInto(col.inner, b, from+j, out.Index(j).Addr().Interface()); err != nil {
			return true, fmt.Errorf("element %d: %w", j, err)
		}
	}
	slice.Set(out)
	return true, nil
}

func (col *arrayColumn) anys(b []byte, from, to int) []any {
	out := make([]any, to-from)
	for j := range out {
		if !col.inner.isNull(b, from+j) {
			out[j] = col.inner.value(b, from+j)
		}
	}
	return out
}

func (col *arrayColumn) value(b []byte, i int) any {
	from, to := col.bounds(b, i)
	out := reflect.MakeSlice(reflect.SliceOf(col.inner.scanType()), to-from, to-from)
	for j := range to - from {
		setNatural(out.Index(j), col.inner, b, from+j)
	}
	return out.Interface()
}

func (col *arrayColumn) scanType() reflect.Type { return reflect.SliceOf(col.inner.scanType()) }
