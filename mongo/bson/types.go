// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

// Type is a BSON element's type byte.
type Type byte

// The BSON types.
const (
	TypeDouble        Type = 0x01
	TypeString        Type = 0x02
	TypeDocument      Type = 0x03
	TypeArray         Type = 0x04
	TypeBinary        Type = 0x05
	TypeUndefined     Type = 0x06
	TypeObjectID      Type = 0x07
	TypeBoolean       Type = 0x08
	TypeDateTime      Type = 0x09
	TypeNull          Type = 0x0A
	TypeRegex         Type = 0x0B
	TypeDBPointer     Type = 0x0C
	TypeJavaScript    Type = 0x0D
	TypeSymbol        Type = 0x0E
	TypeCodeWithScope Type = 0x0F
	TypeInt32         Type = 0x10
	TypeTimestamp     Type = 0x11
	TypeInt64         Type = 0x12
	TypeDecimal128    Type = 0x13
	TypeMinKey        Type = 0xFF
	TypeMaxKey        Type = 0x7F
)

// String names the type as MongoDB's $type operator does.
func (t Type) String() string {
	switch t {
	case TypeDouble:
		return "double"
	case TypeString:
		return "string"
	case TypeDocument:
		return "object"
	case TypeArray:
		return "array"
	case TypeBinary:
		return "binData"
	case TypeUndefined:
		return "undefined"
	case TypeObjectID:
		return "objectId"
	case TypeBoolean:
		return "bool"
	case TypeDateTime:
		return "date"
	case TypeNull:
		return "null"
	case TypeRegex:
		return "regex"
	case TypeDBPointer:
		return "dbPointer"
	case TypeJavaScript:
		return "javascript"
	case TypeSymbol:
		return "symbol"
	case TypeCodeWithScope:
		return "javascriptWithScope"
	case TypeInt32:
		return "int"
	case TypeTimestamp:
		return "timestamp"
	case TypeInt64:
		return "long"
	case TypeDecimal128:
		return "decimal"
	case TypeMinKey:
		return "minKey"
	case TypeMaxKey:
		return "maxKey"
	}
	return fmt.Sprintf("Type(0x%02x)", byte(t))
}

// E is one field of a D.
type E struct {
	Key   string
	Value any
}

// D is a document whose fields keep their order, which a command needs: its
// name must come first.
type D []E

// Map returns d's fields as an M; a later field of the same name wins.
func (d D) Map() M {
	m := make(M, len(d))
	for _, e := range d {
		m[e.Key] = e.Value
	}
	return m
}

// Get returns the value of the first field named key.
func (d D) Get(key string) (any, bool) {
	for _, e := range d {
		if e.Key == key {
			return e.Value, true
		}
	}
	return nil, false
}

// M is a document as a map. Its fields are written in sorted order, so the
// same M always encodes to the same bytes; use D where the order matters.
type M map[string]any

// A is an array.
type A []any

// Binary is binary data with its subtype.
type Binary struct {
	Subtype byte
	Data    []byte
}

// The binary subtypes.
const (
	BinaryGeneric     byte = 0x00
	BinaryFunction    byte = 0x01
	BinaryOld         byte = 0x02
	BinaryUUIDOld     byte = 0x03
	BinaryUUID        byte = 0x04
	BinaryMD5         byte = 0x05
	BinaryEncrypted   byte = 0x06
	BinaryColumn      byte = 0x07
	BinarySensitive   byte = 0x08
	BinaryVector      byte = 0x09
	BinaryUserDefined byte = 0x80
)

// Undefined is the deprecated undefined value.
type Undefined struct{}

// Null is BSON's null, for a D or M that must hold one explicitly; a nil
// interface or pointer writes the same.
type Null struct{}

// MinKey sorts before every other value.
type MinKey struct{}

// MaxKey sorts after every other value.
type MaxKey struct{}

// DateTime is milliseconds since the Unix epoch, UTC.
type DateTime int64

// NewDateTime returns t to the millisecond.
func NewDateTime(t time.Time) DateTime { return DateTime(t.UnixMilli()) }

// Time returns d as a time.Time in UTC.
func (d DateTime) Time() time.Time { return time.UnixMilli(int64(d)).UTC() }

// Timestamp is MongoDB's internal timestamp, seconds and an ordinal within
// the second: an oplog position, a cluster time, an operationTime.
type Timestamp struct {
	T uint32
	I uint32
}

// Compare orders two timestamps: -1, 0 or +1.
func (t Timestamp) Compare(u Timestamp) int {
	switch {
	case t.T < u.T || t.T == u.T && t.I < u.I:
		return -1
	case t == u:
		return 0
	}
	return 1
}

// IsZero reports whether t is the zero timestamp.
func (t Timestamp) IsZero() bool { return t == Timestamp{} }

// Regex is a regular expression and its options.
type Regex struct {
	Pattern string
	Options string
}

// JavaScript is JavaScript code.
type JavaScript string

// Symbol is the deprecated symbol type.
type Symbol string

// CodeWithScope is JavaScript code with its scope, deprecated.
type CodeWithScope struct {
	Code  JavaScript
	Scope any
}

// DBPointer is the deprecated database pointer.
type DBPointer struct {
	DB      string
	Pointer ObjectID
}

// ObjectID is a 12-byte ObjectId: four bytes of seconds, five random to the
// process, and a three-byte counter.
type ObjectID [12]byte

// NilObjectID is the zero ObjectID.
var NilObjectID ObjectID

var (
	objectIDProcess = func() [5]byte {
		var b [5]byte
		_, _ = rand.Read(b[:])
		return b
	}()
	objectIDCounter = func() *atomic.Uint32 {
		var b [4]byte
		_, _ = rand.Read(b[:])
		c := new(atomic.Uint32)
		c.Store(binary.BigEndian.Uint32(b[:]))
		return c
	}()
)

// NewObjectID returns a new ObjectID for now.
func NewObjectID() ObjectID { return NewObjectIDFromTime(time.Now()) }

// NewObjectIDFromTime returns a new ObjectID for t.
func NewObjectIDFromTime(t time.Time) ObjectID {
	var id ObjectID
	binary.BigEndian.PutUint32(id[0:4], uint32(t.Unix()))
	copy(id[4:9], objectIDProcess[:])
	n := objectIDCounter.Add(1)
	id[9], id[10], id[11] = byte(n>>16), byte(n>>8), byte(n)
	return id
}

// ErrInvalidHex is returned for an ObjectID that is not 24 hex digits.
var ErrInvalidHex = errors.New("bson: an ObjectID is 24 hex digits")

// ObjectIDFromHex parses 24 hex digits.
func ObjectIDFromHex(s string) (ObjectID, error) {
	var id ObjectID
	if len(s) != 24 {
		return id, ErrInvalidHex
	}
	if _, err := hex.Decode(id[:], []byte(s)); err != nil {
		return NilObjectID, ErrInvalidHex
	}
	return id, nil
}

// Hex returns the id as 24 hex digits.
func (id ObjectID) Hex() string { return hex.EncodeToString(id[:]) }

// String returns ObjectID("…"), as the shell prints it.
func (id ObjectID) String() string { return `ObjectID("` + id.Hex() + `")` }

// IsZero reports whether id is NilObjectID.
func (id ObjectID) IsZero() bool { return id == NilObjectID }

// Timestamp returns the second the id was made in.
func (id ObjectID) Timestamp() time.Time {
	return time.Unix(int64(binary.BigEndian.Uint32(id[0:4])), 0).UTC()
}

// MarshalText writes the id as hex, so it is a JSON string.
func (id ObjectID) MarshalText() ([]byte, error) { return []byte(id.Hex()), nil }

// UnmarshalText reads hex.
func (id *ObjectID) UnmarshalText(b []byte) error {
	parsed, err := ObjectIDFromHex(string(b))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}
