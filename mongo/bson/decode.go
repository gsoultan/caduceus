// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"sync"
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
	return d.into(rv.Elem(), val, docAsD, noKey, 0)
}

type decoder struct{}

// keyPath names the value being decoded, for an error: a field's name, and
// for an element of an array the element's index after it, as "tags.2". It
// is passed by value and built into a string only when an error needs it, so
// that decoding allocates nothing for it.
type keyPath struct {
	name  []byte // aliases the document
	index int    // the element's index, or -1 for the field itself
}

var noKey = keyPath{index: -1}

func (k keyPath) String() string {
	if k.index < 0 {
		return string(k.name)
	}
	return string(k.name) + "." + strconv.Itoa(k.index)
}

// fieldPath is the path of the field named name.
func fieldPath(name []byte) keyPath { return keyPath{name: name, index: -1} }

// elementPath is the path of element i of the array at key.
func elementPath(key keyPath, i int) keyPath {
	if key.index >= 0 {
		// An array in an array, rare enough to spell out.
		return keyPath{name: []byte(key.String()), index: i}
	}
	return keyPath{name: key.name, index: i}
}

// fail is the error for a value that cannot be decoded into dst.
func (d *decoder) fail(dst reflect.Value, val RawValue, key keyPath, err error) error {
	return &DecodeError{Key: key.String(), Type: val.Type, GoType: dst.Type(), Err: err}
}

// hooks records which of the unmarshaling interfaces a type's pointer has.
type hooks uint8

const (
	hookValueUnmarshaler hooks = 1 << iota
	hookUnmarshaler
)

var hookCache sync.Map // reflect.Type → hooks

// hooksOf reports which of ValueUnmarshaler and Unmarshaler *t implements.
// A predeclared or unnamed type other than a struct has no methods, and is
// answered without a lookup.
func hooksOf(t reflect.Type) hooks {
	if t.PkgPath() == "" && t.Kind() != reflect.Struct {
		return 0
	}
	if h, ok := hookCache.Load(t); ok {
		return h.(hooks)
	}
	var h hooks
	p := reflect.PointerTo(t)
	if p.Implements(typeValueUnmarshaler) {
		h |= hookValueUnmarshaler
	}
	if p.Implements(typeUnmarshaler) {
		h |= hookUnmarshaler
	}
	hookCache.Store(t, h)
	return h
}

func (d *decoder) into(dst reflect.Value, val RawValue, mode docMode, key keyPath, depth int) error {
	if depth > maxDepth {
		return corrupt("nested more than %d deep", maxDepth)
	}
	t := dst.Type()
	if dst.CanAddr() {
		if h := hooksOf(t); h&hookValueUnmarshaler != 0 {
			return dst.Addr().Interface().(ValueUnmarshaler).UnmarshalBSONValue(val.Type, val.Data)
		} else if h&hookUnmarshaler != 0 {
			if val.Type == TypeNull {
				dst.SetZero()
				return nil
			}
			if val.Type != TypeDocument {
				return d.fail(dst, val, key, nil)
			}
			return dst.Addr().Interface().(Unmarshaler).UnmarshalBSON(val.Data)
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
			return d.fail(dst, val, key, nil)
		}
		dst.SetBytes(append([]byte(nil), val.Data...))
		return nil
	case typeTime:
		switch val.Type {
		case TypeDateTime:
			tm, _ := val.Time()
			setTime(dst, tm)
		case TypeTimestamp:
			ts, _ := val.Timestamp()
			setTime(dst, time.Unix(int64(ts.T), 0).UTC())
		case TypeNull:
			dst.SetZero()
		default:
			return d.fail(dst, val, key, nil)
		}
		return nil
	case typeObjectID:
		id, ok := val.ObjectID()
		if !ok {
			if val.Type == TypeNull {
				dst.SetZero()
				return nil
			}
			return d.fail(dst, val, key, nil)
		}
		if dst.CanAddr() {
			*(*ObjectID)(dst.Addr().UnsafePointer()) = id
		} else {
			dst.Set(reflect.ValueOf(id))
		}
		return nil
	case typeDecimal:
		dec, ok := val.Decimal128()
		if !ok {
			return d.nullOr(dst, val, key)
		}
		dst.Set(reflect.ValueOf(dec))
		return nil
	case typeTimestamp:
		ts, ok := val.Timestamp()
		if !ok {
			return d.nullOr(dst, val, key)
		}
		dst.Set(reflect.ValueOf(ts))
		return nil
	case typeDateTime:
		if val.Type != TypeDateTime {
			return d.nullOr(dst, val, key)
		}
		dst.SetInt(int64(binary.LittleEndian.Uint64(val.Data)))
		return nil
	case typeBinary:
		sub, data, ok := val.Binary()
		if !ok {
			return d.nullOr(dst, val, key)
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
			return d.nullOr(dst, val, key)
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
			return d.fail(dst, val, key, errors.New("non-empty interface"))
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
		return d.nullOr(dst, val, key)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		i, ok := val.Int()
		if !ok {
			if val.Type == TypeDateTime {
				i, ok = int64(binary.LittleEndian.Uint64(val.Data)), true
			}
		}
		if !ok {
			return d.nullOr(dst, val, key)
		}
		if dst.OverflowInt(i) {
			return d.fail(dst, val, key, fmt.Errorf("%d overflows", i))
		}
		dst.SetInt(i)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		i, ok := val.Int()
		if !ok {
			return d.nullOr(dst, val, key)
		}
		if i < 0 || dst.OverflowUint(uint64(i)) {
			return d.fail(dst, val, key, fmt.Errorf("%d overflows", i))
		}
		dst.SetUint(uint64(i))
		return nil
	case reflect.Float32, reflect.Float64:
		f, ok := val.Float()
		if !ok {
			if dec, isDec := val.Decimal128(); isDec {
				parsed, err := strconv.ParseFloat(dec.String(), 64)
				if err != nil && !dec.IsNaN() {
					return d.fail(dst, val, key, err)
				}
				f, ok = parsed, true
				if dec.IsNaN() {
					f = math.NaN()
				}
			}
		}
		if !ok {
			return d.nullOr(dst, val, key)
		}
		if t.Kind() == reflect.Float32 && dst.OverflowFloat(f) {
			return d.fail(dst, val, key, fmt.Errorf("%g overflows", f))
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
		return d.nullOr(dst, val, key)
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
			return d.fail(dst, val, key, nil)
		}
		n, err := Raw(val.Data).count()
		if err != nil {
			return err
		}
		// Into a fresh array, never one the destination already has, which
		// a caller decoding into the same value again may still hold; grown
		// in place, which costs one allocation where MakeSlice costs two.
		if n == 0 {
			// Empty, not nil, so that it encodes again as an array.
			dst.Set(reflect.MakeSlice(t, 0, 0))
			return nil
		}
		s := dst
		if !s.CanAddr() {
			s = reflect.New(t).Elem()
		}
		s.SetZero()
		s.Grow(n)
		s.SetLen(n)
		i := 0
		err = Raw(val.Data).eachBytes(func(_ []byte, v RawValue) error {
			err := d.into(s.Index(i), v, mode, elementPath(key, i), depth+1)
			i++
			return err
		})
		if err != nil {
			return err
		}
		if s != dst {
			dst.Set(s)
		}
		return nil
	case reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 && val.Type == TypeBinary {
			_, data, _ := val.Binary()
			if len(data) != t.Len() {
				return d.fail(dst, val, key, fmt.Errorf("%d bytes", len(data)))
			}
			reflect.Copy(dst, reflect.ValueOf(data))
			return nil
		}
		if val.Type != TypeArray {
			return d.nullOr(dst, val, key)
		}
		i := 0
		return Raw(val.Data).eachBytes(func(_ []byte, v RawValue) error {
			if i >= t.Len() {
				return d.fail(dst, val, key, errors.New("too many elements"))
			}
			err := d.into(dst.Index(i), v, mode, elementPath(key, i), depth+1)
			i++
			return err
		})
	case reflect.Map:
		if val.Type == TypeNull || val.Type == TypeUndefined {
			dst.SetZero()
			return nil
		}
		if val.Type != TypeDocument {
			return d.fail(dst, val, key, nil)
		}
		if t.Key().Kind() != reflect.String {
			return d.fail(dst, val, key, errors.New("map keys must be strings"))
		}
		return d.docInto(dst, val, docAsM, depth)
	case reflect.Struct:
		if val.Type == TypeNull || val.Type == TypeUndefined {
			dst.SetZero()
			return nil
		}
		if val.Type != TypeDocument {
			return d.fail(dst, val, key, nil)
		}
		return d.structInto(dst, val, depth)
	}
	return d.fail(dst, val, key, nil)
}

func (d *decoder) nullOr(dst reflect.Value, val RawValue, key keyPath) error {
	if val.Type == TypeNull || val.Type == TypeUndefined {
		dst.SetZero()
		return nil
	}
	return d.fail(dst, val, key, nil)
}

// setTime sets dst, a time.Time, without boxing tm when dst is addressable.
func setTime(dst reflect.Value, tm time.Time) {
	if dst.CanAddr() {
		*(*time.Time)(dst.Addr().UnsafePointer()) = tm
		return
	}
	dst.Set(reflect.ValueOf(tm))
}

func (d *decoder) docInto(dst reflect.Value, val RawValue, mode docMode, depth int) error {
	t := dst.Type()
	if t.Kind() == reflect.Map {
		if dst.IsNil() {
			dst.Set(reflect.MakeMap(t))
		}
		// One element and one key serve every entry: SetMapIndex copies
		// them into the map.
		ev := reflect.New(t.Elem()).Elem()
		kv := reflect.New(t.Key()).Elem()
		return Raw(val.Data).eachBytes(func(k []byte, v RawValue) error {
			ev.SetZero()
			if err := d.into(ev, v, mode, fieldPath(k), depth+1); err != nil {
				return err
			}
			kv.SetString(string(k))
			dst.SetMapIndex(kv, ev)
			return nil
		})
	}
	// A slice of E.
	n, err := Raw(val.Data).count()
	if err != nil {
		return err
	}
	out := make(D, 0, n)
	err = Raw(val.Data).each(func(k string, v RawValue) error {
		x, err := decodeValue(v, mode, depth+1)
		if err != nil {
			return err
		}
		out = append(out, E{Key: k, Value: x})
		return nil
	})
	if err != nil {
		return err
	}
	dst.Set(reflect.ValueOf(out).Convert(t))
	return nil
}

func (d *decoder) structInto(dst reflect.Value, val RawValue, depth int) error {
	info, err := cachedStruct(dst.Type())
	if err != nil {
		return err
	}
	return Raw(val.Data).eachBytes(func(k []byte, v RawValue) error {
		i, ok := info.byName[string(k)]
		if !ok {
			if info.inlineMap == nil {
				return nil
			}
			m := allocField(dst, info.inlineMap)
			if m.IsNil() {
				m.Set(reflect.MakeMap(m.Type()))
			}
			ev := reflect.New(m.Type().Elem()).Elem()
			if err := d.into(ev, v, docAsM, fieldPath(k), depth+1); err != nil {
				return err
			}
			m.SetMapIndex(reflect.ValueOf(string(k)).Convert(m.Type().Key()), ev)
			return nil
		}
		fv := allocField(dst, info.fields[i].index)
		return d.into(fv, v, docAsD, fieldPath(k), depth+1)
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
		n, err := Raw(v.Data).count()
		if err != nil {
			return nil, err
		}
		if mode == docAsM {
			m := make(M, n)
			err := Raw(v.Data).each(func(k string, ev RawValue) error {
				x, err := decodeValue(ev, mode, depth+1)
				m[k] = x
				return err
			})
			return m, err
		}
		doc := make(D, 0, n)
		err = Raw(v.Data).each(func(k string, ev RawValue) error {
			x, err := decodeValue(ev, mode, depth+1)
			doc = append(doc, E{Key: k, Value: x})
			return err
		})
		return doc, err
	case TypeArray:
		n, err := Raw(v.Data).count()
		if err != nil {
			return nil, err
		}
		a := make(A, 0, n)
		err = Raw(v.Data).eachBytes(func(_ []byte, ev RawValue) error {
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
