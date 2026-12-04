// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"time"
)

// ErrNilPointer is returned by Unmarshal for a destination that is not a
// non-nil pointer.
var ErrNilPointer = errors.New("bson: Unmarshal needs a non-nil pointer")

// DecodeError says which value could not be decoded into which Go type.
type DecodeError struct {
	Key    string
	Type   Type
	GoType reflect.Type
	Err    error
}

func (e *DecodeError) Error() string {
	msg := fmt.Sprintf("bson: cannot decode %s into %s", e.Type, e.GoType)
	if e.Key != "" {
		msg = fmt.Sprintf("bson: field %q: cannot decode %s into %s", e.Key, e.Type, e.GoType)
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *DecodeError) Unwrap() error { return e.Err }

var (
	typeUnmarshaler      = reflect.TypeFor[Unmarshaler]()
	typeValueUnmarshaler = reflect.TypeFor[ValueUnmarshaler]()
)

type docMode uint8

const (
	docAsD docMode = iota
	docAsM
)

// Unmarshal decodes the document data into v: a pointer to a struct, a map
// with string keys, a D, an M, a Raw, or an any (which gets a D). Decoding
// into a struct leaves fields the document lacks as they were and ignores
// fields the struct lacks, unless it has an inline map.
func Unmarshal(data []byte, v any) error {
	raw, rest, err := ReadDocument(data)
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return corrupt("%d bytes after the document", len(rest))
	}
	return unmarshalValue(RawValue{Type: TypeDocument, Data: raw}, v)
}

func unmarshalValue(val RawValue, v any) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return ErrNilPointer
	}
	d := decoder{}
	return d.into(rv.Elem(), val, docAsD, "", 0)
}

type decoder struct{}

func (d *decoder) into(dst reflect.Value, val RawValue, mode docMode, key string, depth int) error {
	if depth > maxDepth {
		return corrupt("nested more than %d deep", maxDepth)
	}
	fail := func(err error) error {
		return &DecodeError{Key: key, Type: val.Type, GoType: dst.Type(), Err: err}
	}
	t := dst.Type()
	if dst.CanAddr() {
		if p := dst.Addr(); p.Type().Implements(typeValueUnmarshaler) {
			return p.Interface().(ValueUnmarshaler).UnmarshalBSONValue(val.Type, val.Data)
		}
		if p := dst.Addr(); p.Type().Implements(typeUnmarshaler) {
			if val.Type == TypeNull {
				dst.SetZero()
				return nil
			}
			if val.Type != TypeDocument {
				return fail(nil)
			}
			return p.Interface().(Unmarshaler).UnmarshalBSON(val.Data)
		}
	}
	switch t {
	case typeRawValue:
		dst.Set(reflect.ValueOf(RawValue{Type: val.Type, Data: append([]byte(nil), val.Data...)}))
		return nil
	case typeRaw:
		if val.Type == TypeNull {
			dst.SetZero()
			return nil
		}
		if val.Type != TypeDocument && val.Type != TypeArray {
			return fail(nil)
		}
		dst.SetBytes(append([]byte(nil), val.Data...))
		return nil
	case typeTime:
		switch val.Type {
		case TypeDateTime:
			tm, _ := val.Time()
			dst.Set(reflect.ValueOf(tm))
		case TypeTimestamp:
			ts, _ := val.Timestamp()
			dst.Set(reflect.ValueOf(time.Unix(int64(ts.T), 0).UTC()))
		case TypeNull:
			dst.SetZero()
		default:
			return fail(nil)
		}
		return nil
	case typeObjectID:
		id, ok := val.ObjectID()
		if !ok {
			if val.Type == TypeNull {
				dst.SetZero()
				return nil
			}
			return fail(nil)
		}
		dst.Set(reflect.ValueOf(id))
		return nil
	case typeDecimal:
		dec, ok := val.Decimal128()
		if !ok {
			return d.nullOr(dst, val, fail)
		}
		dst.Set(reflect.ValueOf(dec))
		return nil
	case typeTimestamp:
		ts, ok := val.Timestamp()
		if !ok {
			return d.nullOr(dst, val, fail)
		}
		dst.Set(reflect.ValueOf(ts))
		return nil
	case typeDateTime:
		if val.Type != TypeDateTime {
			return d.nullOr(dst, val, fail)
		}
		dst.SetInt(int64(binary.LittleEndian.Uint64(val.Data)))
		return nil
	case typeBinary:
		sub, data, ok := val.Binary()
		if !ok {
			return d.nullOr(dst, val, fail)
		}
		dst.Set(reflect.ValueOf(Binary{Subtype: sub, Data: append([]byte(nil), data...)}))
		return nil
	case typeRegex, typeDBPointer, typeCodeWithScope, typeMinKey, typeMaxKey, typeUndefined, typeNull, typeJavaScript, typeSymbol:
		x, err := decodeValue(val, mode, depth)
		if err != nil {
			return err
		}
		xv := reflect.ValueOf(x)
		if !xv.IsValid() || !xv.Type().AssignableTo(t) {
			return d.nullOr(dst, val, fail)
		}
		dst.Set(xv)
		return nil
	}
	switch t.Kind() {
	case reflect.Interface:
		if val.Type == TypeNull || val.Type == TypeUndefined {
			dst.SetZero()
			return nil
		}
		if t.NumMethod() != 0 {
			return fail(errors.New("non-empty interface"))
		}
		x, err := decodeValue(val, mode, depth)
		if err != nil {
			return err
		}
		if x == nil {
			dst.SetZero()
		} else {
			dst.Set(reflect.ValueOf(x))
		}
		return nil
	case reflect.Pointer:
		if val.Type == TypeNull || val.Type == TypeUndefined {
			dst.SetZero()
			return nil
		}
		if dst.IsNil() {
			dst.Set(reflect.New(t.Elem()))
		}
		return d.into(dst.Elem(), val, mode, key, depth)
	case reflect.Bool:
		switch val.Type {
		case TypeBoolean:
			dst.SetBool(val.Data[0] != 0)
			return nil
		}
		return d.nullOr(dst, val, fail)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		i, ok := val.Int()
		if !ok {
			if val.Type == TypeDateTime {
				i, ok = int64(binary.LittleEndian.Uint64(val.Data)), true
			}
		}
		if !ok {
			return d.nullOr(dst, val, fail)
		}
		if dst.OverflowInt(i) {
			return fail(fmt.Errorf("%d overflows", i))
		}
		dst.SetInt(i)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		i, ok := val.Int()
		if !ok {
			return d.nullOr(dst, val, fail)
		}
		if i < 0 || dst.OverflowUint(uint64(i)) {
			return fail(fmt.Errorf("%d overflows", i))
		}
		dst.SetUint(uint64(i))
		return nil
	case reflect.Float32, reflect.Float64:
		f, ok := val.Float()
		if !ok {
			if dec, isDec := val.Decimal128(); isDec {
				parsed, err := strconv.ParseFloat(dec.String(), 64)
				if err != nil && !dec.IsNaN() {
					return fail(err)
				}
				f, ok = parsed, true
				if dec.IsNaN() {
					f = math.NaN()
				}
			}
		}
		if !ok {
			return d.nullOr(dst, val, fail)
		}
		if t.Kind() == reflect.Float32 && dst.OverflowFloat(f) {
			return fail(fmt.Errorf("%g overflows", f))
		}
		dst.SetFloat(f)
		return nil
	case reflect.String:
		if s, ok := val.StringValue(); ok {
			dst.SetString(s)
			return nil
		}
		if id, ok := val.ObjectID(); ok {
			dst.SetString(id.Hex())
			return nil
		}
		if dec, ok := val.Decimal128(); ok {
			dst.SetString(dec.String())
			return nil
		}
		return d.nullOr(dst, val, fail)
	case reflect.Slice:
		if val.Type == TypeNull || val.Type == TypeUndefined {
			dst.SetZero()
			return nil
		}
		if t.Elem().Kind() == reflect.Uint8 && val.Type == TypeBinary {
			_, data, _ := val.Binary()
			dst.SetBytes(append(make([]byte, 0, len(data)), data...))
			return nil
		}
		if t.Elem() == typeE && val.Type == TypeDocument {
			return d.docInto(dst, val, docAsD, depth)
		}
		if val.Type != TypeArray {
			return fail(nil)
		}
		var elems []RawValue
		if err := Raw(val.Data).each(func(_ string, v RawValue) error {
			elems = append(elems, v)
			return nil
		}); err != nil {
			return err
		}
		s := reflect.MakeSlice(t, len(elems), len(elems))
		for i, el := range elems {
			if err := d.into(s.Index(i), el, mode, key+"."+strconv.Itoa(i), depth+1); err != nil {
				return err
			}
		}
		dst.Set(s)
		return nil
	case reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 && val.Type == TypeBinary {
			_, data, _ := val.Binary()
			if len(data) != t.Len() {
				return fail(fmt.Errorf("%d bytes", len(data)))
			}
			reflect.Copy(dst, reflect.ValueOf(data))
			return nil
		}
		if val.Type != TypeArray {
			return d.nullOr(dst, val, fail)
		}
		i := 0
		return Raw(val.Data).each(func(_ string, v RawValue) error {
			if i >= t.Len() {
				return fail(errors.New("too many elements"))
			}
			err := d.into(dst.Index(i), v, mode, key+"."+strconv.Itoa(i), depth+1)
			i++
			return err
		})
	case reflect.Map:
		if val.Type == TypeNull || val.Type == TypeUndefined {
			dst.SetZero()
			return nil
		}
		if val.Type != TypeDocument {
			return fail(nil)
		}
		if t.Key().Kind() != reflect.String {
			return fail(errors.New("map keys must be strings"))
		}
		return d.docInto(dst, val, docAsM, depth)
	case reflect.Struct:
		if val.Type == TypeNull || val.Type == TypeUndefined {
			dst.SetZero()
			return nil
		}
		if val.Type != TypeDocument {
			return fail(nil)
		}
		return d.structInto(dst, val, depth)
	}
	return fail(nil)
}

func (d *decoder) nullOr(dst reflect.Value, val RawValue, fail func(error) error) error {
	if val.Type == TypeNull || val.Type == TypeUndefined {
		dst.SetZero()
		return nil
	}
	return fail(nil)
}

func (d *decoder) docInto(dst reflect.Value, val RawValue, mode docMode, depth int) error {
	t := dst.Type()
	if t.Kind() == reflect.Map {
		if dst.IsNil() {
			dst.Set(reflect.MakeMap(t))
		}
		elem := t.Elem()
		return Raw(val.Data).each(func(k string, v RawValue) error {
			ev := reflect.New(elem).Elem()
			if err := d.into(ev, v, mode, k, depth+1); err != nil {
				return err
			}
			dst.SetMapIndex(reflect.ValueOf(k).Convert(t.Key()), ev)
			return nil
		})
	}
	// A slice of E.
	out := reflect.MakeSlice(t, 0, 8)
	err := Raw(val.Data).each(func(k string, v RawValue) error {
		x, err := decodeValue(v, mode, depth+1)
		if err != nil {
			return err
		}
		out = reflect.Append(out, reflect.ValueOf(E{Key: k, Value: x}))
		return nil
	})
	if err != nil {
		return err
	}
	dst.Set(out)
	return nil
}

func (d *decoder) structInto(dst reflect.Value, val RawValue, depth int) error {
	info, err := cachedStruct(dst.Type())
	if err != nil {
		return err
	}
	return Raw(val.Data).each(func(k string, v RawValue) error {
		i, ok := info.byName[k]
		if !ok {
			if info.inlineMap == nil {
				return nil
			}
			m := allocField(dst, info.inlineMap)
			if m.IsNil() {
				m.Set(reflect.MakeMap(m.Type()))
			}
			ev := reflect.New(m.Type().Elem()).Elem()
			if err := d.into(ev, v, docAsM, k, depth+1); err != nil {
				return err
			}
			m.SetMapIndex(reflect.ValueOf(k).Convert(m.Type().Key()), ev)
			return nil
		}
		f := info.fields[i]
		fv := allocField(dst, f.index)
		return d.into(fv, v, docAsD, k, depth+1)
	})
}

// allocField walks to a field, allocating nil embedded pointers on the way.
func allocField(v reflect.Value, index []int) reflect.Value {
	for n, i := range index {
		if n > 0 && v.Kind() == reflect.Pointer {
			if v.IsNil() {
				v.Set(reflect.New(v.Type().Elem()))
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	return v
}

// decodeValue decodes a value to its natural Go value; documents become D or
// M as mode says, arrays A.
func decodeValue(v RawValue, mode docMode, depth int) (any, error) {
	if depth > maxDepth {
		return nil, corrupt("nested more than %d deep", maxDepth)
	}
	switch v.Type {
	case TypeDouble:
		f, _ := v.Float()
		return f, nil
	case TypeString:
		s, _ := v.StringValue()
		return s, nil
	case TypeDocument:
		if mode == docAsM {
			m := M{}
			err := Raw(v.Data).each(func(k string, ev RawValue) error {
				x, err := decodeValue(ev, mode, depth+1)
				m[k] = x
				return err
			})
			return m, err
		}
		doc := D{}
		err := Raw(v.Data).each(func(k string, ev RawValue) error {
			x, err := decodeValue(ev, mode, depth+1)
			doc = append(doc, E{Key: k, Value: x})
			return err
		})
		return doc, err
	case TypeArray:
		a := A{}
		err := Raw(v.Data).each(func(_ string, ev RawValue) error {
			x, err := decodeValue(ev, mode, depth+1)
			a = append(a, x)
			return err
		})
		return a, err
	case TypeBinary:
		sub, data, _ := v.Binary()
		return Binary{Subtype: sub, Data: append([]byte(nil), data...)}, nil
	case TypeUndefined:
		return Undefined{}, nil
	case TypeObjectID:
		id, _ := v.ObjectID()
		return id, nil
	case TypeBoolean:
		return v.Data[0] != 0, nil
	case TypeDateTime:
		return DateTime(int64(binary.LittleEndian.Uint64(v.Data))), nil
	case TypeNull:
		return nil, nil
	case TypeRegex:
		i := indexNUL(v.Data)
		return Regex{Pattern: string(v.Data[:i]), Options: string(v.Data[i+1 : len(v.Data)-1])}, nil
	case TypeDBPointer:
		n := int(binary.LittleEndian.Uint32(v.Data))
		if n < 1 || 4+n+12 != len(v.Data) {
			return nil, corrupt("dbPointer")
		}
		var id ObjectID
		copy(id[:], v.Data[4+n:])
		return DBPointer{DB: string(v.Data[4 : 3+n]), Pointer: id}, nil
	case TypeJavaScript:
		s, _ := v.StringValue()
		return JavaScript(s), nil
	case TypeSymbol:
		s, _ := v.StringValue()
		return Symbol(s), nil
	case TypeCodeWithScope:
		code, scope, ok := v.CodeWithScope()
		if !ok {
			return nil, corrupt("code with scope")
		}
		s, err := decodeValue(RawValue{Type: TypeDocument, Data: scope}, mode, depth+1)
		return CodeWithScope{Code: JavaScript(code), Scope: s}, err
	case TypeInt32:
		return int32(binary.LittleEndian.Uint32(v.Data)), nil
	case TypeTimestamp:
		ts, _ := v.Timestamp()
		return ts, nil
	case TypeInt64:
		return int64(binary.LittleEndian.Uint64(v.Data)), nil
	case TypeDecimal128:
		dec, _ := v.Decimal128()
		return dec, nil
	case TypeMinKey:
		return MinKey{}, nil
	case TypeMaxKey:
		return MaxKey{}, nil
	}
	return nil, corrupt("unknown type 0x%02x", byte(v.Type))
}

func indexNUL(b []byte) int {
	for i, c := range b {
		if c == 0 {
			return i
		}
	}
	return len(b)
}
