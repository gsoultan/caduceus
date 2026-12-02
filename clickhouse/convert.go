// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"database/sql/driver"
	"fmt"
	"math/big"
	"reflect"
	"strconv"
	"time"
)

// The converters take an argument of a batch to the representation its
// column needs, accepting the Go types that hold such a value without loss.

func toInt64(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint64:
		if x > 1<<63-1 {
			return 0, rangeError(x, "a signed integer")
		}
		return int64(x), nil
	case uint:
		if uint64(x) > 1<<63-1 {
			return 0, rangeError(x, "a signed integer")
		}
		return int64(x), nil
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	case time.Duration:
		return int64(x), nil
	case string:
		return strconv.ParseInt(x, 10, 64)
	case *big.Int:
		if x != nil && x.IsInt64() {
			return x.Int64(), nil
		}
	}
	return reflectInt(v)
}

func reflectInt(v any) (int64, error) {
	if x, ok := valuer(v); ok {
		return toInt64(x)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int(), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return toInt64(rv.Uint())
	case reflect.Pointer:
		if !rv.IsNil() {
			return toInt64(rv.Elem().Interface())
		}
	}
	return 0, convertError(v, "an integer")
}

func toUint64(v any) (uint64, error) {
	switch x := v.(type) {
	case uint64:
		return x, nil
	case uint:
		return uint64(x), nil
	case uint32:
		return uint64(x), nil
	case uint16:
		return uint64(x), nil
	case uint8:
		return uint64(x), nil
	case string:
		return strconv.ParseUint(x, 10, 64)
	case *big.Int:
		if x != nil && x.IsUint64() {
			return x.Uint64(), nil
		}
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return rv.Uint(), nil
	}
	n, err := toInt64(v)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, rangeError(n, "an unsigned integer")
	}
	return uint64(n), nil
}

func toFloat64(v any) (float64, error) {
	switch x := v.(type) {
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case string:
		return strconv.ParseFloat(x, 64)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Float32, reflect.Float64:
		return rv.Float(), nil
	}
	n, err := toInt64(v)
	if err != nil {
		return 0, convertError(v, "a float")
	}
	return float64(n), nil
}

func toTime(v any) (time.Time, error) {
	switch x := v.(type) {
	case time.Time:
		return x, nil
	case *time.Time:
		if x != nil {
			return *x, nil
		}
	case int64:
		return time.Unix(x, 0), nil
	case string:
		for _, layout := range [...]string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999", "2006-01-02"} {
			if t, err := time.Parse(layout, x); err == nil {
				return t, nil
			}
		}
	}
	if x, ok := valuer(v); ok {
		return toTime(x)
	}
	return time.Time{}, convertError(v, "a time")
}

func toBytes(v any) ([]byte, string, error) {
	switch x := v.(type) {
	case string:
		return nil, x, nil
	case []byte:
		return x, "", nil
	case *string:
		if x != nil {
			return nil, *x, nil
		}
	}
	if x, ok := valuer(v); ok {
		return toBytes(x)
	}
	rv := reflect.ValueOf(v)
	switch {
	case rv.Kind() == reflect.String:
		return nil, rv.String(), nil
	case rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8:
		return rv.Bytes(), "", nil
	case rv.Kind() == reflect.Array && rv.Type().Elem().Kind() == reflect.Uint8:
		b := make([]byte, rv.Len())
		reflect.Copy(reflect.ValueOf(b), rv)
		return b, "", nil
	}
	if s, ok := v.(fmt.Stringer); ok {
		return nil, s.String(), nil
	}
	return nil, "", convertError(v, "a string")
}

// valuer is what a driver.Valuer gives, if v is one.
func valuer(v any) (any, bool) {
	dv, ok := v.(driver.Valuer)
	if !ok {
		return nil, false
	}
	// A nil pointer to a Valuer with a value receiver, a nil *sql.NullString,
	// would panic in Value: it is NULL, as database/sql takes it.
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
		return nil, true
	}
	x, err := dv.Value()
	if err != nil {
		return nil, false
	}
	return x, true
}

func convertError(v any, want string) error {
	return fmt.Errorf("clickhouse: a %T is not %s", v, want)
}
