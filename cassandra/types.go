// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"fmt"
	"strings"
)

// TypeID is a CQL type's option id.
type TypeID uint16

// The CQL types.
const (
	TypeCustom    TypeID = 0x0000
	TypeASCII     TypeID = 0x0001
	TypeBigint    TypeID = 0x0002
	TypeBlob      TypeID = 0x0003
	TypeBoolean   TypeID = 0x0004
	TypeCounter   TypeID = 0x0005
	TypeDecimal   TypeID = 0x0006
	TypeDouble    TypeID = 0x0007
	TypeFloat     TypeID = 0x0008
	TypeInt       TypeID = 0x0009
	TypeTimestamp TypeID = 0x000b
	TypeUUID      TypeID = 0x000c
	TypeVarchar   TypeID = 0x000d
	TypeVarint    TypeID = 0x000e
	TypeTimeUUID  TypeID = 0x000f
	TypeInet      TypeID = 0x0010
	TypeDate      TypeID = 0x0011
	TypeTime      TypeID = 0x0012
	TypeSmallint  TypeID = 0x0013
	TypeTinyint   TypeID = 0x0014
	TypeDuration  TypeID = 0x0015
	TypeList      TypeID = 0x0020
	TypeMap       TypeID = 0x0021
	TypeSet       TypeID = 0x0022
	TypeUDT       TypeID = 0x0030
	TypeTuple     TypeID = 0x0031
)

// Custom class names the protocol reports for types it has no id for in
// version 4.
const (
	durationClass = "org.apache.cassandra.db.marshal.DurationType"
	vectorClass   = "org.apache.cassandra.db.marshal.VectorType"
)

// Type describes a column's or a bind marker's CQL type.
type Type struct {
	ID TypeID
	// Custom is a custom type's Java class, with its parameters.
	Custom string
	// Elem is a list's, set's or vector's element type, Key and Elem a
	// map's.
	Key, Elem *Type
	// Dimension is a vector's length.
	Dimension int
	// Keyspace and Name name a user-defined type, and Fields are its
	// fields, in order.
	Keyspace, Name string
	Fields         []Field
	// Elems are a tuple's types.
	Elems []Type
}

// Field is a user-defined type's field.
type Field struct {
	Name string
	Type Type
}

var typeNames = map[TypeID]string{
	TypeASCII: "ascii", TypeBigint: "bigint", TypeBlob: "blob", TypeBoolean: "boolean",
	TypeCounter: "counter", TypeDecimal: "decimal", TypeDouble: "double", TypeFloat: "float",
	TypeInt: "int", TypeTimestamp: "timestamp", TypeUUID: "uuid", TypeVarchar: "text",
	TypeVarint: "varint", TypeTimeUUID: "timeuuid", TypeInet: "inet", TypeDate: "date",
	TypeTime: "time", TypeSmallint: "smallint", TypeTinyint: "tinyint", TypeDuration: "duration",
}

// String is the type as CQL writes it.
func (t Type) String() string {
	switch t.ID {
	case TypeCustom:
		if t.Elem != nil {
			return fmt.Sprintf("vector<%s, %d>", t.Elem, t.Dimension)
		}
		return "'" + t.Custom + "'"
	case TypeList:
		return "list<" + t.Elem.String() + ">"
	case TypeSet:
		return "set<" + t.Elem.String() + ">"
	case TypeMap:
		return "map<" + t.Key.String() + ", " + t.Elem.String() + ">"
	case TypeUDT:
		return t.Keyspace + "." + t.Name
	case TypeTuple:
		parts := make([]string, len(t.Elems))
		for i, e := range t.Elems {
			parts[i] = e.String()
		}
		return "tuple<" + strings.Join(parts, ", ") + ">"
	}
	if name, ok := typeNames[t.ID]; ok {
		return name
	}
	return fmt.Sprintf("type(0x%04x)", uint16(t.ID))
}

// readType reads an [option], nested types included.
func (r *reader) readType(depth int) Type {
	if depth > 64 {
		r.err = errMalformed
		return Type{}
	}
	t := Type{ID: TypeID(r.short())}
	switch t.ID {
	case TypeCustom:
		t.Custom = r.string()
		switch {
		case t.Custom == durationClass:
			t = Type{ID: TypeDuration}
		case strings.HasPrefix(t.Custom, vectorClass+"("):
			t.Elem, t.Dimension = parseVector(t.Custom)
			if t.Elem == nil {
				r.err = errMalformed
			}
		}
	case TypeList, TypeSet:
		e := r.readType(depth + 1)
		t.Elem = &e
	case TypeMap:
		k := r.readType(depth + 1)
		v := r.readType(depth + 1)
		t.Key, t.Elem = &k, &v
	case TypeUDT:
		t.Keyspace = r.string()
		t.Name = r.string()
		n := int(r.short())
		if n > len(r.b) {
			r.err = errMalformed
			return t
		}
		t.Fields = make([]Field, 0, n)
		for range n {
			name := r.string()
			t.Fields = append(t.Fields, Field{Name: name, Type: r.readType(depth + 1)})
		}
	case TypeTuple:
		n := int(r.short())
		if n > len(r.b) {
			r.err = errMalformed
			return t
		}
		t.Elems = make([]Type, 0, n)
		for range n {
			t.Elems = append(t.Elems, r.readType(depth+1))
		}
	}
	return t
}

// classTypes maps the marshal classes a vector's element may name.
var classTypes = map[string]TypeID{
	"AsciiType": TypeASCII, "LongType": TypeBigint, "BytesType": TypeBlob, "BooleanType": TypeBoolean,
	"CounterColumnType": TypeCounter, "DecimalType": TypeDecimal, "DoubleType": TypeDouble,
	"FloatType": TypeFloat, "Int32Type": TypeInt, "TimestampType": TypeTimestamp, "UUIDType": TypeUUID,
	"UTF8Type": TypeVarchar, "IntegerType": TypeVarint, "TimeUUIDType": TypeTimeUUID,
	"InetAddressType": TypeInet, "SimpleDateType": TypeDate, "TimeType": TypeTime,
	"ShortType": TypeSmallint, "ByteType": TypeTinyint, "DurationType": TypeDuration,
}

// parseVector parses "...VectorType(...FloatType, 3)", which is how version
// 4 of the protocol names vector<float, 3>.
func parseVector(class string) (*Type, int) {
	inner := strings.TrimSuffix(strings.TrimPrefix(class, vectorClass+"("), ")")
	comma := strings.LastIndexByte(inner, ',')
	if comma < 0 {
		return nil, 0
	}
	dim := 0
	for _, c := range strings.TrimSpace(inner[comma+1:]) {
		if c < '0' || c > '9' || dim > 1<<20 {
			return nil, 0
		}
		dim = dim*10 + int(c-'0')
	}
	elem := strings.TrimSpace(inner[:comma])
	name := elem[strings.LastIndexByte(elem, '.')+1:]
	if id, ok := classTypes[name]; ok {
		return &Type{ID: id}, dim
	}
	return &Type{ID: TypeCustom, Custom: elem}, dim
}

// fixedSize is the encoded size of a vector element of fixed width, or 0
// for one that carries its length.
func fixedSize(id TypeID) int {
	switch id {
	case TypeBoolean, TypeTinyint:
		return 1
	case TypeSmallint:
		return 2
	case TypeInt, TypeFloat, TypeDate:
		return 4
	case TypeBigint, TypeCounter, TypeDouble, TypeTimestamp, TypeTime:
		return 8
	case TypeUUID, TypeTimeUUID:
		return 16
	}
	return 0
}

// Column describes a result column or a bind marker.
type Column struct {
	Keyspace, Table, Name string
	Type                  Type
}

// metadata is a result's or a prepared statement's column metadata.
type metadata struct {
	flags     int32
	columns   []Column
	pageState []byte
	noMeta    bool
	pkIndexes []int
}

// readMetadata reads result metadata or, with prepared, a prepared
// statement's bind marker metadata, which also has partition key indexes.
func (r *reader) readMetadata(prepared bool) metadata {
	var m metadata
	flags := r.int()
	m.flags = flags
	n := int(r.int())
	if n < 0 || n > len(r.b) {
		r.err = errMalformed
		return m
	}
	if prepared {
		pk := int(r.int())
		if pk < 0 || pk > len(r.b) {
			r.err = errMalformed
			return m
		}
		for range pk {
			m.pkIndexes = append(m.pkIndexes, int(r.short()))
		}
	}
	if !prepared && flags&0x0002 != 0 {
		m.pageState = r.bytes()
	}
	if !prepared && flags&0x0004 != 0 {
		m.noMeta = true
		m.columns = make([]Column, n)
		return m
	}
	global := flags&0x0001 != 0
	var ks, table string
	if global {
		ks, table = r.string(), r.string()
	}
	m.columns = make([]Column, 0, n)
	for range n {
		c := Column{Keyspace: ks, Table: table}
		if !global {
			c.Keyspace, c.Table = r.string(), r.string()
		}
		c.Name = r.string()
		c.Type = r.readType(0)
		m.columns = append(m.columns, c)
		if r.err != nil {
			break
		}
	}
	return m
}
