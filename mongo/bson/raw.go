// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

// ErrCorrupt is returned, wrapped with where, for bytes that are not BSON.
var ErrCorrupt = errors.New("bson: corrupt document")

// ErrNotFound is returned by Raw.LookupErr for a key the document lacks.
var ErrNotFound = errors.New("bson: no such field")

// maxDepth bounds how deeply nested a document can be read, so that a
// hostile one cannot exhaust the stack.
const maxDepth = 200

// Raw is one encoded document. It aliases the bytes it was made from.
type Raw []byte

// RawElement is one field of a Raw.
type RawElement struct {
	Key   string
	Value RawValue
}

// RawValue is one encoded value and its type.
type RawValue struct {
	Type Type
	Data []byte
}

func corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrCorrupt}, args...)...)
}

// ReadDocument splits the first document off b, checking only its length.
func ReadDocument(b []byte) (Raw, []byte, error) {
	if len(b) < 5 {
		return nil, b, corrupt("%d bytes is short of a document", len(b))
	}
	n := int(int32(binary.LittleEndian.Uint32(b)))
	if n < 5 || n > len(b) || b[n-1] != 0 {
		return nil, b, corrupt("document length %d with %d bytes", n, len(b))
	}
	return Raw(b[:n:n]), b[n:], nil
}

// Validate checks every element of r, nested documents included.
func (r Raw) Validate() error { return r.validate(0) }

func (r Raw) validate(depth int) error {
	if depth > maxDepth {
		return corrupt("nested more than %d deep", maxDepth)
	}
	if _, rest, err := ReadDocument(r); err != nil {
		return err
	} else if len(rest) != 0 {
		return corrupt("%d bytes after the document", len(rest))
	}
	return r.each(func(_ string, v RawValue) error {
		switch v.Type {
		case TypeDocument, TypeArray:
			return Raw(v.Data).validate(depth + 1)
		case TypeCodeWithScope:
			_, scope, _ := v.CodeWithScope()
			return scope.validate(depth + 1)
		}
		return nil
	})
}

// each walks r's elements. The callback's values alias r.
func (r Raw) each(fn func(key string, v RawValue) error) error {
	return r.eachBytes(func(key []byte, v RawValue) error { return fn(string(key), v) })
}

// eachBytes walks r's elements, each key as the bytes of r it is, for a
// caller that only looks a key up or copies it: it allocates nothing.
func (r Raw) eachBytes(fn func(key []byte, v RawValue) error) error {
	if len(r) < 5 {
		return corrupt("%d bytes is short of a document", len(r))
	}
	b := r[4 : len(r)-1]
	for len(b) > 0 {
		t := Type(b[0])
		end := bytes.IndexByte(b[1:], 0)
		if end < 0 {
			return corrupt("unterminated key")
		}
		key := b[1 : 1+end : 1+end]
		b = b[2+end:]
		n, err := valueLength(t, b)
		if err != nil {
			return fmt.Errorf("%w (field %q)", err, key)
		}
		if err := fn(key, RawValue{Type: t, Data: b[:n:n]}); err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

// count is how many elements r has, each checked as eachBytes checks it.
func (r Raw) count() (int, error) {
	n := 0
	err := r.eachBytes(func([]byte, RawValue) error {
		n++
		return nil
	})
	return n, err
}

// valueLength is how many bytes of b a value of type t takes.
func valueLength(t Type, b []byte) (int, error) {
	need := func(n int) (int, error) {
		if n < 0 || n > len(b) {
			return 0, corrupt("%s value needs %d bytes, %d left", t, n, len(b))
		}
		return n, nil
	}
	lenPrefixed := func(extra int) (int, error) {
		if len(b) < 4 {
			return need(4)
		}
		n := int(int32(binary.LittleEndian.Uint32(b)))
		if n < 0 {
			return 0, corrupt("negative %s length", t)
		}
		return need(4 + n + extra)
	}
	switch t {
	case TypeDouble, TypeDateTime, TypeTimestamp, TypeInt64:
		return need(8)
	case TypeString, TypeJavaScript, TypeSymbol:
		n, err := lenPrefixed(0)
		if err == nil && (n < 5 || b[n-1] != 0) {
			return 0, corrupt("%s not NUL-terminated", t)
		}
		return n, err
	case TypeDocument, TypeArray, TypeCodeWithScope:
		if len(b) < 4 {
			return need(5)
		}
		n := int(int32(binary.LittleEndian.Uint32(b)))
		if n < 5 {
			return 0, corrupt("%s length %d", t, n)
		}
		if _, err := need(n); err != nil {
			return 0, err
		}
		if b[n-1] != 0 && t != TypeCodeWithScope {
			return 0, corrupt("%s not terminated", t)
		}
		return n, nil
	case TypeBinary:
		return lenPrefixed(1)
	case TypeUndefined, TypeNull, TypeMinKey, TypeMaxKey:
		return 0, nil
	case TypeObjectID:
		return need(12)
	case TypeBoolean:
		return need(1)
	case TypeRegex:
		i := bytes.IndexByte(b, 0)
		if i < 0 {
			return 0, corrupt("unterminated regex")
		}
		j := bytes.IndexByte(b[i+1:], 0)
		if j < 0 {
			return 0, corrupt("unterminated regex options")
		}
		return i + j + 2, nil
	case TypeDBPointer:
		n, err := lenPrefixed(12)
		return n, err
	case TypeInt32:
		return need(4)
	case TypeDecimal128:
		return need(16)
	}
	return 0, corrupt("unknown type 0x%02x", byte(t))
}

// Elements returns r's fields in order. Their values alias r.
func (r Raw) Elements() ([]RawElement, error) {
	var out []RawElement
	err := r.each(func(k string, v RawValue) error {
		out = append(out, RawElement{Key: k, Value: v})
		return nil
	})
	return out, err
}

// Lookup returns the value at a path of keys, each into a nested document or
// array, and the zero RawValue when there is none.
func (r Raw) Lookup(keys ...string) RawValue {
	v, _ := r.LookupErr(keys...)
	return v
}

// LookupErr is Lookup with an error for a missing field or a corrupt document.
func (r Raw) LookupErr(keys ...string) (RawValue, error) {
	if len(keys) == 0 {
		return RawValue{}, ErrNotFound
	}
	for {
		found, err := r.lookup(keys[0])
		if err != nil {
			return RawValue{}, err
		}
		if keys = keys[1:]; len(keys) == 0 {
			return found, nil
		}
		if found.Type != TypeDocument && found.Type != TypeArray {
			return RawValue{}, ErrNotFound
		}
		r = Raw(found.Data)
	}
}

// lookup finds one key among r's elements, allocating nothing.
func (r Raw) lookup(key string) (RawValue, error) {
	if len(r) < 5 {
		return RawValue{}, corrupt("%d bytes is short of a document", len(r))
	}
	b := r[4 : len(r)-1]
	for len(b) > 0 {
		t := Type(b[0])
		end := bytes.IndexByte(b[1:], 0)
		if end < 0 {
			return RawValue{}, corrupt("unterminated key")
		}
		k := b[1 : 1+end]
		b = b[2+end:]
		n, err := valueLength(t, b)
		if err != nil {
			return RawValue{}, fmt.Errorf("%w (field %q)", err, k)
		}
		if string(k) == key {
			return RawValue{Type: t, Data: b[:n:n]}, nil
		}
		b = b[n:]
	}
	return RawValue{}, ErrNotFound
}

// String renders r as relaxed extended JSON, for logs and errors.
func (r Raw) String() string {
	var b []byte
	b = appendExtJSONDocument(b, r, false, 0)
	return string(b)
}

// IsZero reports whether v holds nothing: a lookup that found nothing.
func (v RawValue) IsZero() bool { return v.Type == 0 }

// Document returns v as a document, for TypeDocument and TypeArray.
func (v RawValue) Document() (Raw, bool) {
	if v.Type != TypeDocument && v.Type != TypeArray {
		return nil, false
	}
	return Raw(v.Data), true
}

// StringValue returns v as a string, for TypeString, TypeSymbol and
// TypeJavaScript.
func (v RawValue) StringValue() (string, bool) {
	if v.Type != TypeString && v.Type != TypeSymbol && v.Type != TypeJavaScript {
		return "", false
	}
	return string(v.Data[4 : len(v.Data)-1]), true
}

// Int returns any of the integer types, a double with no fraction, or a
// decimal, as an int64.
func (v RawValue) Int() (int64, bool) {
	switch v.Type {
	case TypeInt32:
		return int64(int32(binary.LittleEndian.Uint32(v.Data))), true
	case TypeInt64:
		return int64(binary.LittleEndian.Uint64(v.Data)), true
	case TypeDouble:
		f := math.Float64frombits(binary.LittleEndian.Uint64(v.Data))
		if f == math.Trunc(f) && f >= -1<<63 && f < 1<<63 {
			return int64(f), true
		}
	}
	return 0, false
}

// Float returns any numeric type as a float64.
func (v RawValue) Float() (float64, bool) {
	switch v.Type {
	case TypeDouble:
		return math.Float64frombits(binary.LittleEndian.Uint64(v.Data)), true
	case TypeInt32, TypeInt64:
		i, _ := v.Int()
		return float64(i), true
	}
	return 0, false
}

// Bool returns a boolean; MongoDB's "ok" can be a bool or a number, and so a
// number is true when it is not zero.
func (v RawValue) Bool() (bool, bool) {
	switch v.Type {
	case TypeBoolean:
		return v.Data[0] != 0, true
	case TypeInt32, TypeInt64, TypeDouble:
		f, _ := v.Float()
		return f != 0, true
	}
	return false, false
}

// ObjectID returns v as an ObjectID.
func (v RawValue) ObjectID() (ObjectID, bool) {
	var id ObjectID
	if v.Type != TypeObjectID {
		return id, false
	}
	copy(id[:], v.Data)
	return id, true
}

// Timestamp returns v as a Timestamp.
func (v RawValue) Timestamp() (Timestamp, bool) {
	if v.Type != TypeTimestamp {
		return Timestamp{}, false
	}
	return Timestamp{I: binary.LittleEndian.Uint32(v.Data), T: binary.LittleEndian.Uint32(v.Data[4:])}, true
}

// Time returns a date as a time.Time in UTC.
func (v RawValue) Time() (time.Time, bool) {
	if v.Type != TypeDateTime {
		return time.Time{}, false
	}
	return DateTime(int64(binary.LittleEndian.Uint64(v.Data))).Time(), true
}

// Binary returns v's subtype and bytes, which alias the document.
func (v RawValue) Binary() (byte, []byte, bool) {
	if v.Type != TypeBinary {
		return 0, nil, false
	}
	n := int(binary.LittleEndian.Uint32(v.Data))
	sub := v.Data[4]
	data := v.Data[5 : 5+n]
	if sub == BinaryOld && len(data) >= 4 {
		// The old subtype repeats the length inside.
		data = data[4:]
	}
	return sub, data, true
}

// CodeWithScope returns the code and its scope.
func (v RawValue) CodeWithScope() (string, Raw, bool) {
	if v.Type != TypeCodeWithScope || len(v.Data) < 14 {
		return "", nil, false
	}
	b := v.Data[4:]
	n := int(int32(binary.LittleEndian.Uint32(b)))
	if n < 1 || 4+n > len(b) || b[3+n] != 0 {
		return "", nil, false
	}
	code := string(b[4 : 3+n])
	scope, rest, err := ReadDocument(b[4+n:])
	if err != nil || len(rest) != 0 {
		return "", nil, false
	}
	return code, scope, true
}

// Decimal128 returns v as a Decimal128.
func (v RawValue) Decimal128() (Decimal128, bool) {
	if v.Type != TypeDecimal128 {
		return Decimal128{}, false
	}
	return Decimal128{L: binary.LittleEndian.Uint64(v.Data), H: binary.LittleEndian.Uint64(v.Data[8:])}, true
}

// Interface decodes v to its Go value, nested documents as D.
func (v RawValue) Interface() (any, error) { return decodeValue(v, docAsD, 0) }

// Unmarshal decodes v into out, as Unmarshal decodes a field.
func (v RawValue) Unmarshal(out any) error { return unmarshalValue(v, out) }

// String renders v as relaxed extended JSON.
func (v RawValue) String() string {
	return string(appendExtJSONValue(nil, v, false, 0))
}
