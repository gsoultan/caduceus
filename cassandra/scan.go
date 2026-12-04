// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"fmt"
	"math"
	"math/big"
	"net"
	"reflect"
	"sync"
	"time"
)

var fieldCache sync.Map // reflect.Type → map[string][]int

// scanValue decodes b, a value of type t, into dest, a pointer.
func scanValue(t *Type, b []byte, dest any) error {
	switch d := dest.(type) {
	case nil:
		return nil
	case Unmarshaler:
		return d.UnmarshalCQL(*t, b)
	case *any:
		v, err := decode(t, b)
		*d = v
		return err
	case *[]byte:
		if b == nil {
			*d = nil
		} else {
			*d = append((*d)[:0:0], b...)
		}
		return nil
	}
	v, err := decode(t, b)
	if err != nil {
		return err
	}
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("cassandra: Scan needs a non-nil pointer, not %T", dest)
	}
	if err := assign(rv.Elem(), v); err != nil {
		return fmt.Errorf("cassandra: cannot scan %s into %T: %w", t, dest, err)
	}
	return nil
}

var (
	timeType     = reflect.TypeFor[time.Time]()
	durationType = reflect.TypeFor[time.Duration]()
	bigIntType   = reflect.TypeFor[big.Int]()
	ipType       = reflect.TypeFor[net.IP]()
)

// assign stores v, a decoded value, in dst.
func assign(dst reflect.Value, v any) error {
	if v == nil {
		dst.SetZero()
		return nil
	}
	if dst.Kind() == reflect.Pointer {
		if dst.IsNil() {
			dst.Set(reflect.New(dst.Type().Elem()))
		}
		return assign(dst.Elem(), v)
	}
	sv := reflect.ValueOf(v)
	if dst.Kind() == reflect.Interface && sv.Type().Implements(dst.Type()) {
		dst.Set(sv)
		return nil
	}
	if sv.Type().AssignableTo(dst.Type()) {
		dst.Set(sv)
		return nil
	}
	switch x := v.(type) {
	case int8, int16, int32, int64:
		n := sv.Int()
		switch dst.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			if dst.OverflowInt(n) {
				return fmt.Errorf("%d overflows", n)
			}
			dst.SetInt(n)
			return nil
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			if n < 0 || dst.OverflowUint(uint64(n)) {
				return fmt.Errorf("%d overflows", n)
			}
			dst.SetUint(uint64(n))
			return nil
		case reflect.Float32, reflect.Float64:
			dst.SetFloat(float64(n))
			return nil
		case reflect.Struct:
			if dst.Type() == bigIntType {
				dst.Set(reflect.ValueOf(*big.NewInt(n)))
				return nil
			}
		}
	case *big.Int:
		switch dst.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			if !x.IsInt64() || dst.OverflowInt(x.Int64()) {
				return fmt.Errorf("%s overflows", x)
			}
			dst.SetInt(x.Int64())
			return nil
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			if !x.IsUint64() || dst.OverflowUint(x.Uint64()) {
				return fmt.Errorf("%s overflows", x)
			}
			dst.SetUint(x.Uint64())
			return nil
		case reflect.String:
			dst.SetString(x.String())
			return nil
		case reflect.Struct:
			if dst.Type() == bigIntType {
				dst.Set(reflect.ValueOf(*x))
				return nil
			}
		}
	case float32, float64:
		if dst.Kind() == reflect.Float32 || dst.Kind() == reflect.Float64 {
			f := sv.Float()
			if dst.Kind() == reflect.Float32 && math.Abs(f) > math.MaxFloat32 && !math.IsInf(f, 0) {
				return fmt.Errorf("%g overflows", f)
			}
			dst.SetFloat(f)
			return nil
		}
	case string:
		switch dst.Kind() {
		case reflect.String:
			dst.SetString(x)
			return nil
		case reflect.Slice:
			if dst.Type().Elem().Kind() == reflect.Uint8 {
				dst.SetBytes([]byte(x))
				return nil
			}
		}
	case []byte:
		if dst.Kind() == reflect.String {
			dst.SetString(string(x))
			return nil
		}
	case bool:
		if dst.Kind() == reflect.Bool {
			dst.SetBool(x)
			return nil
		}
	case UUID:
		switch dst.Kind() {
		case reflect.String:
			dst.SetString(x.String())
			return nil
		case reflect.Array:
			if dst.Len() == 16 && dst.Type().Elem().Kind() == reflect.Uint8 {
				reflect.Copy(dst, sv)
				return nil
			}
		case reflect.Slice:
			if dst.Type().Elem().Kind() == reflect.Uint8 {
				dst.SetBytes(x[:])
				return nil
			}
		}
	case net.IP:
		if dst.Kind() == reflect.String {
			dst.SetString(x.String())
			return nil
		}
		if dst.Type().ConvertibleTo(ipType) {
			dst.Set(sv.Convert(dst.Type()))
			return nil
		}
	case Decimal, Duration:
		if dst.Kind() == reflect.String {
			dst.SetString(fmt.Sprint(x))
			return nil
		}
	case time.Time:
		if dst.Kind() == reflect.Int64 && dst.Type() != durationType {
			dst.SetInt(x.UnixMilli())
			return nil
		}
	case time.Duration:
		if dst.Kind() == reflect.Int64 {
			dst.SetInt(int64(x))
			return nil
		}
	case []any:
		switch dst.Kind() {
		case reflect.Slice:
			s := reflect.MakeSlice(dst.Type(), len(x), len(x))
			for i, e := range x {
				if err := assign(s.Index(i), e); err != nil {
					return err
				}
			}
			dst.Set(s)
			return nil
		case reflect.Array:
			if dst.Len() != len(x) {
				return fmt.Errorf("%d elements for an array of %d", len(x), dst.Len())
			}
			for i, e := range x {
				if err := assign(dst.Index(i), e); err != nil {
					return err
				}
			}
			return nil
		case reflect.Map:
			// A set into a map of its elements.
			m := reflect.MakeMapWithSize(dst.Type(), len(x))
			for _, e := range x {
				k := reflect.New(dst.Type().Key()).Elem()
				if err := assign(k, e); err != nil {
					return err
				}
				val := reflect.New(dst.Type().Elem()).Elem()
				if val.Kind() == reflect.Bool {
					val.SetBool(true)
				}
				m.SetMapIndex(k, val)
			}
			dst.Set(m)
			return nil
		case reflect.Struct:
			// A tuple into a struct's fields, in order.
			if dst.NumField() != len(x) {
				return fmt.Errorf("%d elements for %d fields", len(x), dst.NumField())
			}
			for i, e := range x {
				if err := assign(dst.Field(i), e); err != nil {
					return err
				}
			}
			return nil
		}
	case []float32:
		if dst.Kind() == reflect.Slice {
			s := reflect.MakeSlice(dst.Type(), len(x), len(x))
			for i, e := range x {
				if err := assign(s.Index(i), e); err != nil {
					return err
				}
			}
			dst.Set(s)
			return nil
		}
	case map[any]any:
		if dst.Kind() == reflect.Map {
			m := reflect.MakeMapWithSize(dst.Type(), len(x))
			for k, e := range x {
				kv := reflect.New(dst.Type().Key()).Elem()
				if err := assign(kv, k); err != nil {
					return err
				}
				ev := reflect.New(dst.Type().Elem()).Elem()
				if err := assign(ev, e); err != nil {
					return err
				}
				m.SetMapIndex(kv, ev)
			}
			dst.Set(m)
			return nil
		}
	case map[string]any:
		switch dst.Kind() {
		case reflect.Struct:
			fields := structFields(dst.Type())
			for name, e := range x {
				if i, ok := fields[name]; ok {
					if err := assign(dst.FieldByIndex(i), e); err != nil {
						return err
					}
				}
			}
			return nil
		case reflect.Map:
			if dst.Type().Key().Kind() == reflect.String {
				m := reflect.MakeMapWithSize(dst.Type(), len(x))
				for k, e := range x {
					ev := reflect.New(dst.Type().Elem()).Elem()
					if err := assign(ev, e); err != nil {
						return err
					}
					m.SetMapIndex(reflect.ValueOf(k).Convert(dst.Type().Key()), ev)
				}
				dst.Set(m)
				return nil
			}
		}
	}
	if sv.Type().ConvertibleTo(dst.Type()) && sv.Kind() == dst.Kind() {
		dst.Set(sv.Convert(dst.Type()))
		return nil
	}
	return fmt.Errorf("unsupported destination %s", dst.Type())
}
