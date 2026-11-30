// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"reflect"
)

// arrayEncoder encodes an Array column: the offsets, then the elements.
type arrayEncoder struct {
	offsets []uint64
	inner   encoder
}

func (e *arrayEncoder) rows() int { return len(e.offsets) }

func (e *arrayEncoder) total() int {
	if len(e.offsets) == 0 {
		return 0
	}
	return int(e.offsets[len(e.offsets)-1])
}

func (e *arrayEncoder) truncate(n int) {
	e.offsets = e.offsets[:n]
	e.inner.truncate(e.total())
}

func (e *arrayEncoder) prefix(b []byte) []byte { return e.inner.prefix(b) }

func (e *arrayEncoder) data(b []byte) []byte {
	for _, o := range e.offsets {
		b = appendUint64(b, o)
	}
	return e.inner.data(b)
}

func (e *arrayEncoder) appendZero() { e.offsets = append(e.offsets, uint64(e.total())) }

func (e *arrayEncoder) append(v any) error {
	start := e.total()
	n, err := appendElements(v, e.inner)
	if err != nil {
		e.inner.truncate(start)
		return err
	}
	e.offsets = append(e.offsets, uint64(start+n))
	return nil
}

// appendElements appends the elements of a slice to inner.
func appendElements(v any, inner encoder) (int, error) {
	switch x := v.(type) {
	case []string:
		for _, s := range x {
			if err := inner.append(s); err != nil {
				return 0, err
			}
		}
		return len(x), nil
	case []any:
		for i, s := range x {
			if err := inner.append(s); err != nil {
				return 0, fmt.Errorf("element %d: %w", i, err)
			}
		}
		return len(x), nil
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return 0, convertError(v, "a slice")
	}
	for i := range rv.Len() {
		if err := inner.append(rv.Index(i).Interface()); err != nil {
			return 0, fmt.Errorf("element %d: %w", i, err)
		}
	}
	return rv.Len(), nil
}
