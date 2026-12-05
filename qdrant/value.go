// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package qdrant

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"time"

	pw "github.com/gsoultan/caduceus/internal/protowire"
)

// ErrUnsupportedValue is a payload value of a Go type with no JSON-like
// form, such as a channel, or a map whose keys are not strings.
var ErrUnsupportedValue = errors.New("qdrant: unsupported payload value")

const maxDepth = 64

// encodeMap writes a map<string, Value> field: an entry message per key,
// in key order.
func encodeMap(e *pw.Encoder, field int, m map[string]any, depth int) error {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var err error
	for _, k := range keys {
		e.Message(field, func(e *pw.Encoder) {
			e.String(1, k)
			e.Message(2, func(e *pw.Encoder) { err = encodeValue(e, m[k], depth) })
		})
		if err != nil {
			return fmt.Errorf("%w (in key %q)", err, k)
		}
	}
	return nil
}

// encodeValue writes the fields of a qdrant.Value.
func encodeValue(e *pw.Encoder, v any, depth int) error {
	if depth > maxDepth {
		return fmt.Errorf("%w: nested more than %d deep", ErrUnsupportedValue, maxDepth)
	}
	switch v := v.(type) {
	case nil:
		e.Uvarint(1, 0)
	case bool:
		e.Bool(5, v)
	case string:
		e.String(4, v)
	case int:
		e.Int64(3, int64(v))
	case int64:
		e.Int64(3, v)
	case int32:
		e.Int64(3, int64(v))
	case float64:
		e.Double(2, v)
	case float32:
		e.Double(2, float64(v))
	case time.Time:
		e.String(4, v.Format(time.RFC3339Nano))
	case []any:
		var err error
		e.Message(7, func(e *pw.Encoder) {
			for _, x := range v {
				e.Message(1, func(e *pw.Encoder) {
					if err == nil {
						err = encodeValue(e, x, depth+1)
					}
				})
			}
		})
		return err
	case map[string]any:
		var err error
		e.Message(6, func(e *pw.Encoder) { err = encodeMap(e, 1, v, depth+1) })
		return err
	default:
		return encodeReflect(e, v, depth)
	}
	return nil
}

func encodeReflect(e *pw.Encoder, v any, depth int) error {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return encodeValue(e, nil, depth)
		}
		return encodeValue(e, rv.Elem().Interface(), depth+1)
	case reflect.Bool:
		e.Bool(5, rv.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		e.Int64(3, rv.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		u := rv.Uint()
		if u > math.MaxInt64 {
			return fmt.Errorf("%w: %d overflows an int64", ErrUnsupportedValue, u)
		}
		e.Int64(3, int64(u))
	case reflect.Float32, reflect.Float64:
		e.Double(2, rv.Float())
	case reflect.String:
		e.String(4, rv.String())
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			return encodeValue(e, nil, depth)
		}
		list := make([]any, rv.Len())
		for i := range list {
			list[i] = rv.Index(i).Interface()
		}
		return encodeValue(e, list, depth)
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("%w: %T", ErrUnsupportedValue, v)
		}
		if rv.IsNil() {
			return encodeValue(e, nil, depth)
		}
		m := make(map[string]any, rv.Len())
		for _, k := range rv.MapKeys() {
			m[k.String()] = rv.MapIndex(k).Interface()
		}
		return encodeValue(e, m, depth)
	default:
		return fmt.Errorf("%w: %T", ErrUnsupportedValue, v)
	}
	return nil
}

// decodeValue reads a qdrant.Value into nil, bool, int64, float64, string,
// []any or map[string]any.
func decodeValue(b []byte, depth int) (any, error) {
	if depth > maxDepth {
		return nil, pw.ErrMalformed
	}
	var out any
	err := pw.Each(b, func(f pw.Field) error {
		var err error
		switch f.Num {
		case 1:
			out = nil
		case 2:
			out = f.Double()
		case 3:
			out = f.Int64()
		case 4:
			out = f.String()
		case 5:
			out = f.Bool()
		case 6:
			m := map[string]any{}
			err = pw.Each(f.Bytes, func(entry pw.Field) error {
				if entry.Num != 1 || entry.Wire != pw.Bytes {
					return nil
				}
				return decodeMapEntry(entry.Bytes, m, depth+1)
			})
			out = m
		case 7:
			list := []any{}
			err = pw.Each(f.Bytes, func(item pw.Field) error {
				if item.Num != 1 || item.Wire != pw.Bytes {
					return nil
				}
				v, err := decodeValue(item.Bytes, depth+1)
				list = append(list, v)
				return err
			})
			out = list
		}
		return err
	})
	return out, err
}

// decodeMapEntry reads one entry of a map<string, Value> into m.
func decodeMapEntry(b []byte, m map[string]any, depth int) error {
	var key string
	var value any
	err := pw.Each(b, func(f pw.Field) error {
		switch f.Num {
		case 1:
			key = f.String()
		case 2:
			v, err := decodeValue(f.Bytes, depth)
			value = v
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	m[key] = value
	return nil
}
