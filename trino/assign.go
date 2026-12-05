// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"database/sql"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// ErrNull is a NULL scanned into a destination that cannot hold one; scan
// into a pointer to a pointer, or into *any, to accept NULL.
var ErrNull = errors.New("cannot scan NULL into a non-pointer destination")

// Assign copies a value, as Type.Convert makes it, into dest:
//
//   - *any takes any value.
//   - *string takes strings, and the text of numbers, booleans, decimals
//     and times.
//   - The integer pointers take integers in range, and decimals with no
//     fraction; the float pointers take numbers and decimals.
//   - *bool, *[]byte (a copy), *time.Time, *[]any and *map[string]any take
//     their own kind.
//   - A sql.Scanner scans the value.
//   - A pointer to a pointer is set to nil for NULL, or to a new value.
//   - A pointer to a type whose kind is one of these, such as a named
//     string, takes what that kind does.
func Assign(dest, v any) error {
	switch d := dest.(type) {
	case nil:
		return errors.New("destination is nil")
	case *any:
		*d = v
		return nil
	case sql.Scanner:
		return d.Scan(v)
	}
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("destination %T is not a non-nil pointer", dest)
	}
	return assign(rv.Elem(), v)
}

var (
	timeType  = reflect.TypeFor[time.Time]()
	bytesType = reflect.TypeFor[[]byte]()
)

func assign(d reflect.Value, v any) error {
	if d.Kind() == reflect.Pointer {
		if v == nil {
			d.SetZero()
			return nil
		}
		p := reflect.New(d.Type().Elem())
		if err := assign(p.Elem(), v); err != nil {
			return err
		}
		d.Set(p)
		return nil
	}
	if d.Kind() == reflect.Interface && d.NumMethod() == 0 {
		if v == nil {
			d.SetZero()
		} else {
			d.Set(reflect.ValueOf(v))
		}
		return nil
	}
	if v == nil {
		return ErrNull
	}
	if d.Type() == timeType {
		if t, ok := v.(time.Time); ok {
			d.Set(reflect.ValueOf(t))
			return nil
		}
		return mismatch(d, v)
	}
	switch d.Kind() {
	case reflect.String:
		switch v := v.(type) {
		case string:
			d.SetString(v)
		case int64:
			d.SetString(strconv.FormatInt(v, 10))
		case float64:
			d.SetString(strconv.FormatFloat(v, 'g', -1, 64))
		case bool:
			d.SetString(strconv.FormatBool(v))
		case time.Time:
			d.SetString(v.Format(time.RFC3339Nano))
		case []byte:
			d.SetString(string(v))
		default:
			return mismatch(d, v)
		}
		return nil
	case reflect.Bool:
		if b, ok := v.(bool); ok {
			d.SetBool(b)
			return nil
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := toInt(v)
		if err != nil {
			return err
		}
		if d.OverflowInt(n) {
			return fmt.Errorf("%d overflows %s", n, d.Type())
		}
		d.SetInt(n)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := toInt(v)
		if err != nil {
			return err
		}
		if n < 0 || d.OverflowUint(uint64(n)) {
			return fmt.Errorf("%d overflows %s", n, d.Type())
		}
		d.SetUint(uint64(n))
		return nil
	case reflect.Float32, reflect.Float64:
		var f float64
		switch v := v.(type) {
		case float64:
			f = v
		case int64:
			f = float64(v)
		case string:
			var err error
			if f, err = strconv.ParseFloat(v, 64); err != nil {
				return mismatch(d, v)
			}
		default:
			return mismatch(d, v)
		}
		if d.Kind() == reflect.Float32 && !math.IsInf(f, 0) && !math.IsNaN(f) && math.Abs(f) > math.MaxFloat32 {
			return fmt.Errorf("%g overflows float32", f)
		}
		d.SetFloat(f)
		return nil
	case reflect.Slice:
		if d.Type().Elem().Kind() == reflect.Uint8 {
			switch v := v.(type) {
			case []byte:
				d.SetBytes(append([]byte(nil), v...))
				return nil
			case string:
				d.SetBytes([]byte(v))
				return nil
			}
		}
	}
	if rv := reflect.ValueOf(v); rv.Type().AssignableTo(d.Type()) {
		d.Set(rv)
		return nil
	}
	return mismatch(d, v)
}

// toInt takes an integer, or a decimal whose fraction is zero.
func toInt(v any) (int64, error) {
	switch v := v.(type) {
	case int64:
		return v, nil
	case string:
		whole, frac, _ := strings.Cut(v, ".")
		if strings.Trim(frac, "0") != "" {
			return 0, fmt.Errorf("%s has a fraction", v)
		}
		n, err := strconv.ParseInt(whole, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("%q is not an integer in range", v)
		}
		return n, nil
	}
	return 0, fmt.Errorf("cannot scan %T into an integer", v)
}

func mismatch(d reflect.Value, v any) error {
	return fmt.Errorf("cannot scan %T into %s", v, d.Type())
}
