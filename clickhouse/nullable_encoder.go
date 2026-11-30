// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import "reflect"

// nullableEncoder encodes a Nullable column: the null map, then the values,
// zero where NULL.
type nullableEncoder struct {
	nulls []byte
	inner encoder
}

func (e *nullableEncoder) rows() int { return len(e.nulls) }

func (e *nullableEncoder) truncate(n int) {
	e.nulls = e.nulls[:n]
	e.inner.truncate(n)
}

func (e *nullableEncoder) prefix(b []byte) []byte { return e.inner.prefix(b) }

func (e *nullableEncoder) data(b []byte) []byte { return e.inner.data(append(b, e.nulls...)) }

func (e *nullableEncoder) appendZero() {
	e.nulls = append(e.nulls, 1)
	e.inner.appendZero()
}

func (e *nullableEncoder) append(v any) error {
	if isNil(v) {
		e.appendZero()
		return nil
	}
	if err := e.inner.append(deref(v)); err != nil {
		return err
	}
	e.nulls = append(e.nulls, 0)
	return nil
}

// isNil reports whether v is nil, a nil pointer, or a driver.Valuer whose
// value is nil.
func isNil(v any) bool {
	if v == nil {
		return true
	}
	if x, ok := valuer(v); ok {
		return x == nil
	}
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}

// deref is what v points to, or the value of a driver.Valuer.
func deref(v any) any {
	if x, ok := valuer(v); ok {
		return x
	}
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.Type().Elem().Kind() != reflect.Struct {
		return rv.Elem().Interface()
	}
	return v
}
