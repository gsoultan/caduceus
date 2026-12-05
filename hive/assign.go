// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package hive

import (
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"time"
)

// ErrNull is a NULL scanned into a destination that cannot hold one; scan
// into a pointer, *any or a sql.Null type instead.
var ErrNull = errors.New("NULL into a destination that cannot hold it")

var timeType = reflect.TypeOf(time.Time{})

func assign(dest, v any) error {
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
	return assignValue(rv.Elem(), v)
}

func assignValue(d reflect.Value, v any) error {
	if d.Kind() == reflect.Pointer {
		if v == nil {
			d.SetZero()
			return nil
		}
		p := reflect.New(d.Type().Elem())
		if err := assignValue(p.Elem(), v); err != nil {
			return err
		}
		d.Set(p)
		return nil
	}
	if v == nil {
		if d.Kind() == reflect.Interface {
			d.SetZero()
			return nil
		}
		return ErrNull
	}
	if d.Type() == timeType {
		if t, ok := v.(time.Time); ok {
			d.Set(reflect.ValueOf(t))
			return nil
		}
		return fmt.Errorf("cannot scan %T into time.Time", v)
	}
	switch d.Kind() {
	case reflect.String:
		switch x := v.(type) {
		case string:
			d.SetString(x)
		case int64:
			d.SetString(strconv.FormatInt(x, 10))
		case float64:
			d.SetString(strconv.FormatFloat(x, 'g', -1, 64))
		case bool:
			d.SetString(strconv.FormatBool(x))
		case time.Time:
			d.SetString(x.Format(time.RFC3339Nano))
		default:
			return fmt.Errorf("cannot scan %T into %s", v, d.Type())
		}
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, ok := v.(int64)
		if !ok {
			return fmt.Errorf("cannot scan %T into %s", v, d.Type())
		}
		if d.OverflowInt(n) {
			return fmt.Errorf("%d overflows %s", n, d.Type())
		}
		d.SetInt(n)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, ok := v.(int64)
		if !ok || n < 0 || d.OverflowUint(uint64(n)) {
			return fmt.Errorf("cannot scan %v into %s", v, d.Type())
		}
		d.SetUint(uint64(n))
		return nil
	case reflect.Float32, reflect.Float64:
		switch x := v.(type) {
		case float64:
			d.SetFloat(x)
		case int64:
			d.SetFloat(float64(x))
		default:
			return fmt.Errorf("cannot scan %T into %s", v, d.Type())
		}
		return nil
	case reflect.Bool:
		if b, ok := v.(bool); ok {
			d.SetBool(b)
			return nil
		}
	}
	if rv := reflect.ValueOf(v); rv.Type().AssignableTo(d.Type()) {
		d.Set(rv)
		return nil
	}
	return fmt.Errorf("cannot scan %T into %s", v, d.Type())
}
