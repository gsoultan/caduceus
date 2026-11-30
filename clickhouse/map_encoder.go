// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"reflect"
)

// mapEncoder encodes a Map column: the offsets, then the keys, then the
// values.
type mapEncoder struct {
	offsets      []uint64
	keys, values encoder
}

func (e *mapEncoder) rows() int { return len(e.offsets) }

func (e *mapEncoder) total() int {
	if len(e.offsets) == 0 {
		return 0
	}
	return int(e.offsets[len(e.offsets)-1])
}

func (e *mapEncoder) truncate(n int) {
	e.offsets = e.offsets[:n]
	e.keys.truncate(e.total())
	e.values.truncate(e.total())
}

func (e *mapEncoder) prefix(b []byte) []byte { return e.values.prefix(e.keys.prefix(b)) }

func (e *mapEncoder) data(b []byte) []byte {
	for _, o := range e.offsets {
		b = appendUint64(b, o)
	}
	return e.values.data(e.keys.data(b))
}

func (e *mapEncoder) appendZero() { e.offsets = append(e.offsets, uint64(e.total())) }

func (e *mapEncoder) append(v any) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Map {
		return convertError(v, "a map")
	}
	start := e.total()
	iter := rv.MapRange()
	for iter.Next() {
		if err := e.keys.append(iter.Key().Interface()); err != nil {
			e.keys.truncate(start)
			e.values.truncate(start)
			return fmt.Errorf("key %v: %w", iter.Key(), err)
		}
		if err := e.values.append(iter.Value().Interface()); err != nil {
			e.keys.truncate(start)
			e.values.truncate(start)
			return fmt.Errorf("value of %v: %w", iter.Key(), err)
		}
	}
	e.offsets = append(e.offsets, uint64(start+rv.Len()))
	return nil
}
