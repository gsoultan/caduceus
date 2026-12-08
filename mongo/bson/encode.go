// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ErrNotDocument is returned by Marshal for a value that is not a document.
var ErrNotDocument = errors.New("bson: not a document")

var (
	typeTime           = reflect.TypeFor[time.Time]()
	typeObjectID       = reflect.TypeFor[ObjectID]()
	typeDecimal        = reflect.TypeFor[Decimal128]()
	typeTimestamp      = reflect.TypeFor[Timestamp]()
	typeDateTime       = reflect.TypeFor[DateTime]()
	typeBinary         = reflect.TypeFor[Binary]()
	typeRegex          = reflect.TypeFor[Regex]()
	typeJavaScript     = reflect.TypeFor[JavaScript]()
	typeSymbol         = reflect.TypeFor[Symbol]()
	typeCodeWithScope  = reflect.TypeFor[CodeWithScope]()
	typeDBPointer      = reflect.TypeFor[DBPointer]()
	typeMinKey         = reflect.TypeFor[MinKey]()
	typeMaxKey         = reflect.TypeFor[MaxKey]()
	typeNull           = reflect.TypeFor[Null]()
	typeUndefined      = reflect.TypeFor[Undefined]()
	typeD              = reflect.TypeFor[D]()
	typeE              = reflect.TypeFor[E]()
	typeM              = reflect.TypeFor[M]()
	typeA              = reflect.TypeFor[A]()
	typeRaw            = reflect.TypeFor[Raw]()
	typeRawValue       = reflect.TypeFor[RawValue]()
	typeBytes          = reflect.TypeFor[[]byte]()
	typeAny            = reflect.TypeFor[any]()
	typeMarshaler      = reflect.TypeFor[Marshaler]()
	typeValueMarshaler = reflect.TypeFor[ValueMarshaler]()
)

// Marshal encodes v as a document: a D, an M or any map with string keys, a
// struct or a pointer to one, a Raw, or a Marshaler.
func Marshal(v any) ([]byte, error) {
	// Room for a typical document up front, where growing from nothing
	// would reallocate it five or six times on the way.
	return AppendDocument(make([]byte, 0, 256), v)
}

// AppendDocument appends v, encoded as Marshal does, to dst.
func AppendDocument(dst []byte, v any) ([]byte, error) {
	e := encoder{}
	return e.document(dst, reflect.ValueOf(v), 0)
}

// MarshalValue encodes any value, document or not, returning its type.
func MarshalValue(v any) (Type, []byte, error) {
	e := encoder{}
	var b []byte
	b = append(b, 0, 'v', 0)
	b, err := e.element(b, 0, "", reflect.ValueOf(v), field{}, 0)
	if err != nil {
		return 0, nil, err
	}
	return Type(b[3]), b[5:], nil
}

type encoder struct{}

func (e *encoder) document(dst []byte, v reflect.Value, depth int) ([]byte, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("bson: nested more than %d deep", maxDepth)
	}
	for v.IsValid() && (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) {
		if v.IsNil() {
			return nil, fmt.Errorf("%w: nil", ErrNotDocument)
		}
		if v.Type().Implements(typeMarshaler) {
			break
		}
		v = v.Elem()
	}
	if !v.IsValid() {
		return nil, fmt.Errorf("%w: nil", ErrNotDocument)
	}
	if v.Type().Implements(typeMarshaler) {
		b, err := v.Interface().(Marshaler).MarshalBSON()
		if err != nil {
			return nil, err
		}
		if _, rest, err := ReadDocument(b); err != nil || len(rest) != 0 {
			return nil, fmt.Errorf("bson: %s.MarshalBSON did not return one document", v.Type())
		}
		return append(dst, b...), nil
	}
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	var err error
	switch {
	case v.Type() == typeRaw:
		raw := v.Bytes()
		if _, rest, err := ReadDocument(raw); err != nil || len(rest) != 0 {
			return nil, fmt.Errorf("bson: Raw is not one document: %w", err)
		}
		return append(dst[:start], raw...), nil
	case v.Type() == typeD || v.Kind() == reflect.Slice && v.Type().Elem() == typeE:
		for i := range v.Len() {
			el := v.Index(i).Interface().(E)
			if dst, err = e.element(dst, start, el.Key, reflect.ValueOf(el.Value), field{}, depth); err != nil {
				return nil, err
			}
		}
	case v.Kind() == reflect.Map:
		if dst, err = e.mapFields(dst, start, v, nil, depth); err != nil {
			return nil, err
		}
	case v.Kind() == reflect.Struct && !isSpecialStruct(v.Type()):
		info, err := cachedStruct(v.Type())
		if err != nil {
			return nil, err
		}
		for _, f := range info.fields {
			fv, ok := fieldValue(v, f.index)
			if !ok || f.omitEmpty && isEmpty(fv) {
				continue
			}
			if dst, err = e.element(dst, start, f.name, fv, f, depth); err != nil {
				return nil, err
			}
		}
		if info.inlineMap != nil {
			if m, ok := fieldValue(v, info.inlineMap); ok {
				if dst, err = e.mapFields(dst, start, m, info.byName, depth); err != nil {
					return nil, err
				}
			}
		}
	default:
		return nil, fmt.Errorf("%w: %s", ErrNotDocument, v.Type())
	}
	dst = append(dst, 0)
	n := len(dst) - start
	if n > math.MaxInt32 {
		return nil, errors.New("bson: document too large")
	}
	binary.LittleEndian.PutUint32(dst[start:], uint32(n))
	return dst, nil
}

func fieldValue(v reflect.Value, index []int) (reflect.Value, bool) {
	for n, i := range index {
		if n > 0 && v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return reflect.Value{}, false
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	return v, true
}

func (e *encoder) mapFields(dst []byte, start int, v reflect.Value, skip map[string]int, depth int) ([]byte, error) {
	if v.Type().Key().Kind() != reflect.String {
		return nil, fmt.Errorf("%w: map keys are %s, not strings", ErrNotDocument, v.Type().Key())
	}
	keys := v.MapKeys()
	slices.SortFunc(keys, func(a, b reflect.Value) int { return strings.Compare(a.String(), b.String()) })
	var err error
	for _, k := range keys {
		if _, dup := skip[k.String()]; dup {
			return nil, fmt.Errorf("bson: inline map key %q is also a field", k.String())
		}
		if dst, err = e.element(dst, start, k.String(), v.MapIndex(k), field{}, depth); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func isSpecialStruct(t reflect.Type) bool {
	switch t {
	case typeTime, typeDecimal, typeTimestamp, typeBinary, typeRegex, typeCodeWithScope,
		typeDBPointer, typeMinKey, typeMaxKey, typeNull, typeUndefined, typeRawValue:
		return true
	}
	return false
}

func isEmpty(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Slice, reflect.Map, reflect.String:
		return v.Len() == 0
	case reflect.Pointer, reflect.Interface:
		return v.IsNil()
	case reflect.Struct:
		if v.Type() == typeTime {
			return v.Interface().(time.Time).IsZero()
		}
	}
	return v.IsZero()
}

// element appends one field: its type byte, key and value.
func (e *encoder) element(dst []byte, docStart int, key string, v reflect.Value, f field, depth int) ([]byte, error) {
	if strings.IndexByte(key, 0) >= 0 {
		return nil, fmt.Errorf("bson: key %q holds a NUL", key)
	}
	typePos := len(dst)
	dst = append(dst, 0)
	dst = append(dst, key...)
	dst = append(dst, 0)
	t, dst, err := e.value(dst, v, f, depth)
	if err != nil {
		if key != "" {
			return nil, fmt.Errorf("field %q: %w", key, err)
		}
		return nil, err
	}
	dst[typePos] = byte(t)
	return dst, nil
}

// value appends v's encoding and returns its type.
func (e *encoder) value(dst []byte, v reflect.Value, f field, depth int) (Type, []byte, error) {
	if !v.IsValid() {
		return TypeNull, dst, nil
	}
	t := v.Type()
	if t.Implements(typeValueMarshaler) {
		if (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && v.IsNil() {
			return TypeNull, dst, nil
		}
		vt, b, err := v.Interface().(ValueMarshaler).MarshalBSONValue()
		if err != nil {
			return 0, nil, err
		}
		if n, err := valueLength(vt, b); err != nil || n != len(b) {
			return 0, nil, fmt.Errorf("bson: %s.MarshalBSONValue returned a malformed %s", t, vt)
		}
		return vt, append(dst, b...), nil
	}
	if t.Implements(typeMarshaler) {
		if (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && v.IsNil() {
			return TypeNull, dst, nil
		}
		b, err := e.document(dst, v, depth+1)
		return TypeDocument, b, err
	}
	switch t {
	case typeTime:
		tm := v.Interface().(time.Time)
		return TypeDateTime, binary.LittleEndian.AppendUint64(dst, uint64(tm.UnixMilli())), nil
	case typeObjectID:
		id := v.Interface().(ObjectID)
		return TypeObjectID, append(dst, id[:]...), nil
	case typeDateTime:
		return TypeDateTime, binary.LittleEndian.AppendUint64(dst, uint64(v.Int())), nil
	case typeTimestamp:
		ts := v.Interface().(Timestamp)
		dst = binary.LittleEndian.AppendUint32(dst, ts.I)
		return TypeTimestamp, binary.LittleEndian.AppendUint32(dst, ts.T), nil
	case typeDecimal:
		d := v.Interface().(Decimal128)
		dst = binary.LittleEndian.AppendUint64(dst, d.L)
		return TypeDecimal128, binary.LittleEndian.AppendUint64(dst, d.H), nil
	case typeBinary:
		b := v.Interface().(Binary)
		return TypeBinary, appendBinary(dst, b.Subtype, b.Data), nil
	case typeRegex:
		r := v.Interface().(Regex)
		if strings.IndexByte(r.Pattern, 0) >= 0 || strings.IndexByte(r.Options, 0) >= 0 {
			return 0, nil, errors.New("bson: regex holds a NUL")
		}
		opts := []byte(r.Options)
		slices.Sort(opts)
		dst = append(append(dst, r.Pattern...), 0)
		return TypeRegex, append(append(dst, opts...), 0), nil
	case typeJavaScript:
		return TypeJavaScript, appendString(dst, v.String()), nil
	case typeSymbol:
		return TypeSymbol, appendString(dst, v.String()), nil
	case typeCodeWithScope:
		c := v.Interface().(CodeWithScope)
		start := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = appendString(dst, string(c.Code))
		scope := c.Scope
		if scope == nil {
			scope = D{}
		}
		dst, err := e.document(dst, reflect.ValueOf(scope), depth+1)
		if err != nil {
			return 0, nil, err
		}
		binary.LittleEndian.PutUint32(dst[start:], uint32(len(dst)-start))
		return TypeCodeWithScope, dst, nil
	case typeDBPointer:
		p := v.Interface().(DBPointer)
		return TypeDBPointer, append(appendString(dst, p.DB), p.Pointer[:]...), nil
	case typeMinKey:
		return TypeMinKey, dst, nil
	case typeMaxKey:
		return TypeMaxKey, dst, nil
	case typeNull:
		return TypeNull, dst, nil
	case typeUndefined:
		return TypeUndefined, dst, nil
	case typeRaw:
		if v.Len() == 0 {
			return TypeNull, dst, nil
		}
		b, err := e.document(dst, v, depth+1)
		return TypeDocument, b, err
	case typeRawValue:
		rv := v.Interface().(RawValue)
		if rv.Type == 0 {
			return TypeNull, dst, nil
		}
		if n, err := valueLength(rv.Type, rv.Data); err != nil || n != len(rv.Data) {
			return 0, nil, fmt.Errorf("bson: malformed RawValue of type %s", rv.Type)
		}
		return rv.Type, append(dst, rv.Data...), nil
	case typeD, typeM:
		b, err := e.document(dst, v, depth+1)
		return TypeDocument, b, err
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return TypeNull, dst, nil
		}
		return e.value(dst, v.Elem(), f, depth)
	case reflect.Bool:
		if v.Bool() {
			return TypeBoolean, append(dst, 1), nil
		}
		return TypeBoolean, append(dst, 0), nil
	case reflect.Int8, reflect.Int16, reflect.Int32:
		return TypeInt32, binary.LittleEndian.AppendUint32(dst, uint32(int32(v.Int()))), nil
	case reflect.Int, reflect.Int64:
		i := v.Int()
		if f.minSize && i >= math.MinInt32 && i <= math.MaxInt32 {
			return TypeInt32, binary.LittleEndian.AppendUint32(dst, uint32(int32(i))), nil
		}
		return TypeInt64, binary.LittleEndian.AppendUint64(dst, uint64(i)), nil
	case reflect.Uint8, reflect.Uint16:
		return TypeInt32, binary.LittleEndian.AppendUint32(dst, uint32(v.Uint())), nil
	case reflect.Uint32, reflect.Uint, reflect.Uint64, reflect.Uintptr:
		u := v.Uint()
		if u > math.MaxInt64 {
			return 0, nil, fmt.Errorf("bson: %d overflows int64", u)
		}
		if f.minSize && u <= math.MaxInt32 {
			return TypeInt32, binary.LittleEndian.AppendUint32(dst, uint32(u)), nil
		}
		return TypeInt64, binary.LittleEndian.AppendUint64(dst, u), nil
	case reflect.Float32, reflect.Float64:
		return TypeDouble, binary.LittleEndian.AppendUint64(dst, math.Float64bits(v.Float())), nil
	case reflect.String:
		if !utf8Valid(v.String()) {
			return 0, nil, fmt.Errorf("bson: string is not valid UTF-8")
		}
		return TypeString, appendString(dst, v.String()), nil
	case reflect.Map, reflect.Struct:
		b, err := e.document(dst, v, depth+1)
		return TypeDocument, b, err
	case reflect.Slice:
		if v.IsNil() && t != typeA {
			return TypeNull, dst, nil
		}
		if t.Elem().Kind() == reflect.Uint8 {
			return TypeBinary, appendBinary(dst, BinaryGeneric, v.Bytes()), nil
		}
		if t.Elem() == typeE {
			b, err := e.document(dst, v, depth+1)
			return TypeDocument, b, err
		}
		return e.array(dst, v, depth)
	case reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			b := make([]byte, v.Len())
			reflect.Copy(reflect.ValueOf(b), v)
			return TypeBinary, appendBinary(dst, BinaryGeneric, b), nil
		}
		return e.array(dst, v, depth)
	}
	return 0, nil, fmt.Errorf("bson: cannot encode a %s", t)
}

func (e *encoder) array(dst []byte, v reflect.Value, depth int) (Type, []byte, error) {
	if depth > maxDepth {
		return 0, nil, fmt.Errorf("bson: nested more than %d deep", maxDepth)
	}
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	var err error
	for i := range v.Len() {
		if dst, err = e.element(dst, start, strconv.Itoa(i), v.Index(i), field{}, depth+1); err != nil {
			return 0, nil, err
		}
	}
	dst = append(dst, 0)
	binary.LittleEndian.PutUint32(dst[start:], uint32(len(dst)-start))
	return TypeArray, dst, nil
}

func appendString(dst []byte, s string) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)+1))
	return append(append(dst, s...), 0)
}

func appendBinary(dst []byte, subtype byte, data []byte) []byte {
	if subtype == BinaryOld {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(data)+4))
		dst = append(dst, subtype)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(data)))
		return append(dst, data...)
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(data)))
	dst = append(dst, subtype)
	return append(dst, data...)
}
