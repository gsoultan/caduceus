// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"fmt"
	"math"
	"reflect"
	"time"
)

// Record is one row of a result: a value per column, in Keys' order.
//
// The values are of these Go types: nil, bool, int64, float64, string,
// []byte, []any, map[string]any, Node, Relationship, Path, Date, LocalTime,
// OffsetTime, LocalDateTime, time.Time (a ZONED DATETIME), Duration,
// Point2D, Point3D, or UnknownZoneDateTime.
type Record struct {
	Keys   []string
	Values []any
	index  map[string]int
}

// Get returns the value of the column named key.
func (r *Record) Get(key string) (any, bool) {
	i, ok := r.index[key]
	if !ok {
		return nil, false
	}
	return r.Values[i], true
}

// Scan copies the record's values into dest, one per column. A destination
// is a pointer to a value's own type, to any, or to a type the value
// converts to: an integer into any integer type it fits, a list into a
// slice and a map into a map of the element types its values convert to,
// a Date or LocalDateTime into a time.Time. NULL goes into a pointer, a
// slice, a map or any as nil; into anything else it is ErrNull. A nil
// destination skips its column.
func (r *Record) Scan(dest ...any) error {
	if len(dest) != len(r.Values) {
		return fmt.Errorf("neo4j: Scan given %d destinations for %d columns", len(dest), len(r.Values))
	}
	for i, d := range dest {
		if d == nil {
			continue
		}
		if err := assign(d, r.Values[i]); err != nil {
			return fmt.Errorf("neo4j: column %q: %w", r.Keys[i], err)
		}
	}
	return nil
}

// Get returns the value of the column named key as a T, converted as Scan
// converts.
func Get[T any](r *Record, key string) (T, error) {
	var out T
	v, ok := r.Get(key)
	if !ok {
		return out, fmt.Errorf("neo4j: no column %q", key)
	}
	if err := assign(&out, v); err != nil {
		return out, fmt.Errorf("neo4j: column %q: %w", key, err)
	}
	return out, nil
}

func assign(dest, v any) error {
	switch d := dest.(type) {
	case *any:
		*d = v
		return nil
	case *string:
		if s, ok := v.(string); ok {
			*d = s
			return nil
		}
	case *int64:
		if n, ok := v.(int64); ok {
			*d = n
			return nil
		}
	case *int:
		if n, ok := v.(int64); ok && n >= math.MinInt && n <= math.MaxInt {
			*d = int(n)
			return nil
		}
	case *float64:
		switch f := v.(type) {
		case float64:
			*d = f
			return nil
		case int64:
			*d = float64(f)
			return nil
		}
	case *bool:
		if b, ok := v.(bool); ok {
			*d = b
			return nil
		}
	case *time.Time:
		switch t := v.(type) {
		case time.Time:
			*d = t
			return nil
		case Date:
			*d = t.Time
			return nil
		case LocalDateTime:
			*d = t.Time
			return nil
		}
	}
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("destination %T is not a non-nil pointer", dest)
	}
	return convert(rv.Elem(), v, 0)
}

// convert sets dst to v, converting as Scan describes.
func convert(dst reflect.Value, v any, depth int) error {
	if depth > maxDepth {
		return fmt.Errorf("nested more than %d deep", maxDepth)
	}
	t := dst.Type()
	if v == nil {
		switch t.Kind() {
		case reflect.Pointer, reflect.Slice, reflect.Map, reflect.Interface:
			dst.SetZero()
			return nil
		}
		return fmt.Errorf("%w: %s", ErrNull, t)
	}
	src := reflect.ValueOf(v)
	if src.Type().AssignableTo(t) {
		dst.Set(src)
		return nil
	}
	switch t.Kind() {
	case reflect.Pointer:
		elem := reflect.New(t.Elem())
		if err := convert(elem.Elem(), v, depth+1); err != nil {
			return err
		}
		dst.Set(elem)
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if n, ok := v.(int64); ok {
			if dst.OverflowInt(n) {
				return fmt.Errorf("%d overflows %s", n, t)
			}
			dst.SetInt(n)
			return nil
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if n, ok := v.(int64); ok {
			if n < 0 || dst.OverflowUint(uint64(n)) {
				return fmt.Errorf("%d overflows %s", n, t)
			}
			dst.SetUint(uint64(n))
			return nil
		}
	case reflect.Float32, reflect.Float64:
		switch f := v.(type) {
		case float64:
			dst.SetFloat(f)
			return nil
		case int64:
			dst.SetFloat(float64(f))
			return nil
		}
	case reflect.String:
		if s, ok := v.(string); ok {
			dst.SetString(s)
			return nil
		}
	case reflect.Bool:
		if b, ok := v.(bool); ok {
			dst.SetBool(b)
			return nil
		}
	case reflect.Slice:
		if list, ok := v.([]any); ok {
			out := reflect.MakeSlice(t, len(list), len(list))
			for i, e := range list {
				if err := convert(out.Index(i), e, depth+1); err != nil {
					return fmt.Errorf("element %d: %w", i, err)
				}
			}
			dst.Set(out)
			return nil
		}
	case reflect.Map:
		if m, ok := v.(map[string]any); ok && t.Key().Kind() == reflect.String {
			out := reflect.MakeMapWithSize(t, len(m))
			for k, e := range m {
				ev := reflect.New(t.Elem()).Elem()
				if err := convert(ev, e, depth+1); err != nil {
					return fmt.Errorf("key %q: %w", k, err)
				}
				out.SetMapIndex(reflect.ValueOf(k).Convert(t.Key()), ev)
			}
			dst.Set(out)
			return nil
		}
	case reflect.Struct:
		if t == reflect.TypeFor[time.Time]() {
			switch tv := v.(type) {
			case Date:
				dst.Set(reflect.ValueOf(tv.Time))
				return nil
			case LocalDateTime:
				dst.Set(reflect.ValueOf(tv.Time))
				return nil
			}
		}
	}
	return fmt.Errorf("cannot scan %T into %s", v, t)
}
