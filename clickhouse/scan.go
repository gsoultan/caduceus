// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"database/sql"
	"fmt"
	"reflect"
)

// scanInto writes value i of col into dest. The two columns most results
// are made of are called directly, which spares an interface call or two
// for every value.
func scanInto(col column, b []byte, i int, dest any) error {
	switch c := col.(type) {
	case *fixedColumn:
		if ok, err := c.scan(b, i, dest); ok {
			return err
		}
	case *stringColumn:
		if ok, err := scanBytes(c.bytes(b, i), dest); ok {
			return err
		}
	default:
		if dest == nil {
			return nil
		}
		if col.isNull(b, i) {
			return scanNull(dest)
		}
		if ok, err := col.scan(b, i, dest); ok {
			return err
		}
	}
	if dest == nil {
		return nil
	}
	return scanOther(col, b, i, dest)
}

// scanOther writes a value into a destination no column knows: any, a
// sql.Scanner, a pointer to a pointer, or a type the natural value converts
// to, such as a named integer type.
func scanOther(col column, b []byte, i int, dest any) error {
	switch d := dest.(type) {
	case *any:
		*d = col.value(b, i)
		return nil
	case sql.Scanner:
		return d.Scan(col.value(b, i))
	}
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("destination %T is not a non-nil pointer", dest)
	}
	target := rv.Elem()
	if target.Kind() == reflect.Pointer {
		p := reflect.New(target.Type().Elem())
		if err := scanInto(col, b, i, p.Interface()); err != nil {
			return err
		}
		target.Set(p)
		return nil
	}
	natural := col.value(b, i)
	if natural == nil {
		return fmt.Errorf("cannot scan a %s into %s", col.scanType(), target.Type())
	}
	v := reflect.ValueOf(natural)
	switch {
	case v.Type().AssignableTo(target.Type()):
		target.Set(v)
		return nil
	case convertible(v.Type(), target.Type()):
		target.Set(v.Convert(target.Type()))
		return nil
	}
	return fmt.Errorf("cannot scan a %s into %s", v.Type(), target.Type())
}

// convertible reports whether a value of from converts to to without a
// change of meaning: number to number, string to string.
func convertible(from, to reflect.Type) bool {
	numeric := func(k reflect.Kind) bool {
		return k >= reflect.Int && k <= reflect.Float64
	}
	switch {
	case numeric(from.Kind()) && numeric(to.Kind()):
		return true
	case from.Kind() == reflect.String && to.Kind() == reflect.String:
		return true
	case from.Kind() == reflect.Bool && to.Kind() == reflect.Bool:
		return true
	}
	return from.ConvertibleTo(to) && from.Kind() == to.Kind()
}

func scanNull(dest any) error {
	switch d := dest.(type) {
	case *any:
		*d = nil
		return nil
	case sql.Scanner:
		return d.Scan(nil)
	case *sql.RawBytes:
		*d = nil
		return nil
	case *[]byte:
		*d = nil
		return nil
	}
	rv := reflect.ValueOf(dest)
	if rv.Kind() == reflect.Pointer && !rv.IsNil() {
		switch rv.Elem().Kind() {
		case reflect.Pointer, reflect.Slice, reflect.Map, reflect.Interface:
			rv.Elem().SetZero()
			return nil
		}
	}
	return errNull
}

// setNatural sets rv, an element of a slice or map of col's scanType, to
// value i: a NULL leaves it nil.
func setNatural(rv reflect.Value, col column, b []byte, i int) {
	if col.isNull(b, i) {
		return
	}
	natural := col.value(b, i)
	if natural == nil {
		return
	}
	v := reflect.ValueOf(natural)
	switch {
	case v.Type().AssignableTo(rv.Type()):
		rv.Set(v)
	case rv.Kind() == reflect.Pointer && v.Type().AssignableTo(rv.Type().Elem()):
		p := reflect.New(rv.Type().Elem())
		p.Elem().Set(v)
		rv.Set(p)
	case rv.Kind() == reflect.String:
		rv.SetString(fmt.Sprint(natural))
	}
}
