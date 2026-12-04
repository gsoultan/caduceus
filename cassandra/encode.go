// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/netip"
	"reflect"
	"strings"
	"time"
)

// Marshaler is a type that encodes itself as a CQL value.
type Marshaler interface {
	MarshalCQL(t Type) ([]byte, error)
}

// Unmarshaler is a type that decodes itself from a CQL value; b is nil for
// null and is only valid during the call.
type Unmarshaler interface {
	UnmarshalCQL(t Type, b []byte) error
}

type unset struct{}

// Unset, as an argument, leaves a bind marker unset: an insert writes no
// value for the column, rather than a null that is a tombstone.
var Unset any = unset{}

// unsetValue is what encode returns for Unset: isUnset knows it by its
// address, so no value can be mistaken for it.
var unsetValue = []byte{0}

func isUnset(v []byte) bool { return len(v) == 1 && &v[0] == &unsetValue[0] }

// encode is v as a value of type t; nil is null.
func encode(t *Type, v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	if _, ok := v.(unset); ok {
		return unsetValue, nil
	}
	if m, ok := v.(Marshaler); ok {
		return m.MarshalCQL(*t)
	}
	b, err := appendValue(make([]byte, 0, 16), t, v)
	if err != nil {
		return nil, err
	}
	return b, nil
}

func mismatch(t *Type, v any) error {
	return fmt.Errorf("cassandra: cannot encode %T as %s", v, t)
}

// appendValue appends v's encoding, without a length.
func appendValue(b []byte, t *Type, v any) ([]byte, error) {
	switch t.ID {
	case TypeASCII, TypeVarchar:
		switch s := v.(type) {
		case string:
			return append(b, s...), nil
		case []byte:
			return append(b, s...), nil
		case fmt.Stringer:
			return append(b, s.String()...), nil
		}
	case TypeBlob:
		switch s := v.(type) {
		case []byte:
			return append(b, s...), nil
		case string:
			return append(b, s...), nil
		}
	case TypeBoolean:
		if x, ok := v.(bool); ok {
			if x {
				return append(b, 1), nil
			}
			return append(b, 0), nil
		}
	case TypeBigint, TypeCounter, TypeInt, TypeSmallint, TypeTinyint:
		n, ok, err := integer(v, t)
		if err != nil {
			return nil, err
		}
		if ok {
			switch t.ID {
			case TypeInt:
				return binary.BigEndian.AppendUint32(b, uint32(n)), nil
			case TypeSmallint:
				return binary.BigEndian.AppendUint16(b, uint16(n)), nil
			case TypeTinyint:
				return append(b, byte(n)), nil
			}
			return binary.BigEndian.AppendUint64(b, uint64(n)), nil
		}
	case TypeDouble, TypeFloat:
		var f float64
		switch x := v.(type) {
		case float64:
			f = x
		case float32:
			f = float64(x)
		default:
			n, ok, err := integer(v, &Type{ID: TypeBigint})
			if err != nil || !ok {
				return nil, mismatch(t, v)
			}
			f = float64(n)
		}
		if t.ID == TypeFloat {
			return binary.BigEndian.AppendUint32(b, math.Float32bits(float32(f))), nil
		}
		return binary.BigEndian.AppendUint64(b, math.Float64bits(f)), nil
	case TypeTimestamp:
		switch x := v.(type) {
		case time.Time:
			return binary.BigEndian.AppendUint64(b, uint64(x.UnixMilli())), nil
		case int64:
			return binary.BigEndian.AppendUint64(b, uint64(x)), nil
		}
	case TypeDate:
		if x, ok := v.(time.Time); ok {
			y, m, d := x.Date()
			days := time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Unix() / 86400
			return binary.BigEndian.AppendUint32(b, uint32(days+dateEpoch)), nil
		}
	case TypeTime:
		switch x := v.(type) {
		case time.Duration:
			return binary.BigEndian.AppendUint64(b, uint64(x)), nil
		case time.Time:
			h, m, s := x.Clock()
			d := time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(s)*time.Second + time.Duration(x.Nanosecond())
			return binary.BigEndian.AppendUint64(b, uint64(d)), nil
		}
	case TypeUUID, TypeTimeUUID:
		switch x := v.(type) {
		case UUID:
			return append(b, x[:]...), nil
		case [16]byte:
			return append(b, x[:]...), nil
		case []byte:
			if len(x) == 16 {
				return append(b, x...), nil
			}
		case string:
			u, err := ParseUUID(x)
			if err != nil {
				return nil, err
			}
			return append(b, u[:]...), nil
		}
	case TypeVarint:
		switch x := v.(type) {
		case *big.Int:
			return appendVarint(b, x), nil
		case big.Int:
			return appendVarint(b, &x), nil
		default:
			n, ok, err := integer(v, t)
			if err != nil {
				return nil, err
			}
			if ok {
				return appendVarint(b, big.NewInt(n)), nil
			}
		}
	case TypeDecimal:
		var d Decimal
		switch x := v.(type) {
		case Decimal:
			d = x
		case *Decimal:
			d = *x
		case string:
			var err error
			if d, err = ParseDecimal(x); err != nil {
				return nil, err
			}
		case float64:
			var err error
			if d, err = ParseDecimal(fmt.Sprint(x)); err != nil {
				return nil, err
			}
		default:
			n, ok, err := integer(v, &Type{ID: TypeBigint})
			if err != nil || !ok {
				return nil, mismatch(t, v)
			}
			d = Decimal{Unscaled: big.NewInt(n)}
		}
		if d.Unscaled == nil {
			d.Unscaled = new(big.Int)
		}
		b = binary.BigEndian.AppendUint32(b, uint32(d.Scale))
		return appendVarint(b, d.Unscaled), nil
	case TypeInet:
		switch x := v.(type) {
		case net.IP:
			if ip4 := x.To4(); ip4 != nil {
				return append(b, ip4...), nil
			}
			if len(x) == 16 {
				return append(b, x...), nil
			}
		case netip.Addr:
			if x.Is4() || x.Is4In6() {
				a := x.Unmap().As4()
				return append(b, a[:]...), nil
			}
			a := x.As16()
			return append(b, a[:]...), nil
		case string:
			ip, err := netip.ParseAddr(x)
			if err != nil {
				return nil, fmt.Errorf("cassandra: invalid inet %q", x)
			}
			return appendValue(b, t, ip)
		}
	case TypeDuration:
		switch x := v.(type) {
		case Duration:
			b = appendVint(b, int64(x.Months))
			b = appendVint(b, int64(x.Days))
			return appendVint(b, x.Nanoseconds), nil
		case time.Duration:
			b = appendVint(b, 0)
			b = appendVint(b, 0)
			return appendVint(b, int64(x)), nil
		}
	case TypeList, TypeSet:
		return appendCollection(b, t, v)
	case TypeMap:
		return appendMap(b, t, v)
	case TypeTuple:
		return appendTuple(b, t, v)
	case TypeUDT:
		return appendUDT(b, t, v)
	case TypeCustom:
		if t.Elem != nil {
			return appendVector(b, t, v)
		}
		if x, ok := v.([]byte); ok {
			return append(b, x...), nil
		}
	}
	// A pointer, or a named type of a kind the cases take.
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return nil, nil
		}
		return appendValue(b, t, rv.Elem().Interface())
	case reflect.String:
		if rv.Type() != reflect.TypeFor[string]() {
			return appendValue(b, t, rv.String())
		}
	case reflect.Bool:
		if rv.Type() != reflect.TypeFor[bool]() {
			return appendValue(b, t, rv.Bool())
		}
	case reflect.Float32, reflect.Float64:
		if rv.Type() != reflect.TypeFor[float64]() {
			return appendValue(b, t, rv.Float())
		}
	}
	return nil, mismatch(t, v)
}

// integer is v as an int64 if it is an integer that fits t.
func integer(v any, t *Type) (int64, bool, error) {
	rv := reflect.ValueOf(v)
	var n int64
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n = rv.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		u := rv.Uint()
		if u > math.MaxInt64 {
			return 0, false, fmt.Errorf("cassandra: %d overflows %s", u, t)
		}
		n = int64(u)
	default:
		return 0, false, nil
	}
	var lo, hi int64 = math.MinInt64, math.MaxInt64
	switch t.ID {
	case TypeInt:
		lo, hi = math.MinInt32, math.MaxInt32
	case TypeSmallint:
		lo, hi = math.MinInt16, math.MaxInt16
	case TypeTinyint:
		lo, hi = math.MinInt8, math.MaxInt8
	}
	if n < lo || n > hi {
		return 0, false, fmt.Errorf("cassandra: %d overflows %s", n, t)
	}
	return n, true, nil
}

// appendElem appends one [bytes] element of a collection, tuple or UDT.
func appendElem(b []byte, t *Type, v any) ([]byte, error) {
	if v == nil {
		return binary.BigEndian.AppendUint32(b, math.MaxUint32), nil
	}
	start := len(b)
	b = append(b, 0, 0, 0, 0)
	b, err := appendValue(b, t, v)
	if err != nil {
		return nil, err
	}
	binary.BigEndian.PutUint32(b[start:], uint32(len(b)-start-4))
	return b, nil
}

func appendCollection(b []byte, t *Type, v any) ([]byte, error) {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			return binary.BigEndian.AppendUint32(b, 0), nil
		}
		b = binary.BigEndian.AppendUint32(b, uint32(rv.Len()))
		for i := range rv.Len() {
			var err error
			if b, err = appendElem(b, t.Elem, rv.Index(i).Interface()); err != nil {
				return nil, err
			}
		}
		return b, nil
	case reflect.Map:
		// A set from a map's keys.
		if t.ID != TypeSet {
			break
		}
		b = binary.BigEndian.AppendUint32(b, uint32(rv.Len()))
		it := rv.MapRange()
		for it.Next() {
			var err error
			if b, err = appendElem(b, t.Elem, it.Key().Interface()); err != nil {
				return nil, err
			}
		}
		return b, nil
	case reflect.Pointer:
		if !rv.IsNil() {
			return appendCollection(b, t, rv.Elem().Interface())
		}
	}
	return nil, mismatch(t, v)
}

func appendMap(b []byte, t *Type, v any) ([]byte, error) {
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer && !rv.IsNil() {
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Map {
		return nil, mismatch(t, v)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(rv.Len()))
	it := rv.MapRange()
	for it.Next() {
		var err error
		if b, err = appendElem(b, t.Key, it.Key().Interface()); err != nil {
			return nil, err
		}
		if b, err = appendElem(b, t.Elem, it.Value().Interface()); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func appendTuple(b []byte, t *Type, v any) ([]byte, error) {
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer && !rv.IsNil() {
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		if rv.Len() != len(t.Elems) {
			return nil, fmt.Errorf("cassandra: %d values for %s", rv.Len(), t)
		}
		for i := range t.Elems {
			var err error
			if b, err = appendElem(b, &t.Elems[i], rv.Index(i).Interface()); err != nil {
				return nil, err
			}
		}
		return b, nil
	case reflect.Struct:
		if rv.NumField() != len(t.Elems) {
			return nil, fmt.Errorf("cassandra: %d fields for %s", rv.NumField(), t)
		}
		for i := range t.Elems {
			var err error
			if b, err = appendElem(b, &t.Elems[i], rv.Field(i).Interface()); err != nil {
				return nil, err
			}
		}
		return b, nil
	}
	return nil, mismatch(t, v)
}

func appendUDT(b []byte, t *Type, v any) ([]byte, error) {
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer && !rv.IsNil() {
		rv = rv.Elem()
	}
	var get func(name string) (any, bool)
	switch {
	case rv.Kind() == reflect.Map && rv.Type().Key().Kind() == reflect.String:
		get = func(name string) (any, bool) {
			f := rv.MapIndex(reflect.ValueOf(name).Convert(rv.Type().Key()))
			if !f.IsValid() {
				return nil, false
			}
			return f.Interface(), true
		}
	case rv.Kind() == reflect.Struct:
		fields := structFields(rv.Type())
		get = func(name string) (any, bool) {
			i, ok := fields[name]
			if !ok {
				return nil, false
			}
			return rv.FieldByIndex(i).Interface(), true
		}
	default:
		return nil, mismatch(t, v)
	}
	for i := range t.Fields {
		f, _ := get(t.Fields[i].Name)
		var err error
		if b, err = appendElem(b, &t.Fields[i].Type, f); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func appendVector(b []byte, t *Type, v any) ([]byte, error) {
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer && !rv.IsNil() {
		rv = rv.Elem()
	}
	if (rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array) || rv.Len() != t.Dimension {
		return nil, fmt.Errorf("cassandra: cannot encode %T as %s", v, t)
	}
	size := fixedSize(t.Elem.ID)
	for i := range rv.Len() {
		e := rv.Index(i).Interface()
		if size > 0 {
			var err error
			if b, err = appendValue(b, t.Elem, e); err != nil {
				return nil, err
			}
			continue
		}
		elem, err := appendValue(nil, t.Elem, e)
		if err != nil {
			return nil, err
		}
		b = appendUvint(b, uint64(len(elem)))
		b = append(b, elem...)
	}
	return b, nil
}

// structFields maps the CQL names of a struct's exported fields to their
// indexes: a cql tag's name, or else the field's name in lower case.
func structFields(t reflect.Type) map[string][]int {
	if cached, ok := fieldCache.Load(t); ok {
		return cached.(map[string][]int)
	}
	out := map[string][]int{}
	for _, f := range reflect.VisibleFields(t) {
		if !f.IsExported() || f.Anonymous {
			continue
		}
		name := strings.ToLower(f.Name)
		if tag, ok := f.Tag.Lookup("cql"); ok {
			if tag == "-" {
				continue
			}
			if n, _, _ := strings.Cut(tag, ","); n != "" {
				name = n
			}
		}
		out[name] = f.Index
	}
	fieldCache.Store(t, out)
	return out
}
