// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"database/sql"
	"encoding/binary"
	"reflect"
	"time"
)

// Column describes one column of a result.
type Column struct {
	// Name is the column's name in the result, its alias if it has one.
	Name string
	// Table is the table's alias in the query, empty for an expression.
	Table string
	// Collation is the id of the column's collation; 63 means bytes, not text.
	Collation uint16
	// Length is the column's maximum length in bytes.
	Length uint32
	// Type is the MySQL type code, such as 0x03 for INT or 0xfd for VARCHAR.
	Type byte
	// Flags are the column's flags: 0x0001 NOT NULL, 0x0020 UNSIGNED, 0x0080
	// BINARY, and the rest the server documents.
	Flags uint16
	// Decimals is the number of digits after the point, for a DECIMAL, a
	// floating-point column, or a temporal type's fractional seconds.
	Decimals byte
}

// Unsigned reports whether the column is an UNSIGNED integer.
func (c *Column) Unsigned() bool { return c.Flags&flagUnsigned != 0 }

// Nullable reports whether the column may hold NULL.
func (c *Column) Nullable() bool { return c.Flags&flagNotNull == 0 }

// Binary reports whether the column holds bytes rather than text.
func (c *Column) Binary() bool { return c.Collation == binaryCollation }

// parseColumn reads a Protocol::ColumnDefinition41.
func parseColumn(p []byte) (Column, bool) {
	var col Column
	rest := p
	var table, name []byte
	for i := range 6 {
		s, _, n, ok := readLenencString(rest)
		if !ok {
			return col, false
		}
		switch i {
		case 2:
			table = s
		case 4:
			name = s
		}
		rest = rest[n:]
	}
	// The length of the fixed fields, 0x0c, then the fields.
	if len(rest) < 13 {
		return col, false
	}
	col.Name, col.Table = string(name), string(table)
	col.Collation = binary.LittleEndian.Uint16(rest[1:])
	col.Length = binary.LittleEndian.Uint32(rest[3:])
	col.Type = rest[7]
	col.Flags = binary.LittleEndian.Uint16(rest[8:])
	col.Decimals = rest[10]
	return col, true
}

// DatabaseTypeName is the column's type as SQL names it, such as "VARCHAR",
// "VARBINARY", "TEXT" or "UNSIGNED BIGINT".
func (c *Column) DatabaseTypeName() string {
	name := typeName(c.Type)
	switch {
	case c.Binary() && (c.Type == typeVarchar || c.Type == typeVarString):
		name = "VARBINARY"
	case c.Binary() && c.Type == typeString:
		name = "BINARY"
	case !c.Binary() && isBlob(c.Type):
		name = "TEXT"
	case c.Flags&flagEnum != 0:
		name = "ENUM"
	case c.Flags&flagSet != 0:
		name = "SET"
	}
	if c.Unsigned() && isNumeric(c.Type) {
		return "UNSIGNED " + name
	}
	return name
}

// VariableLength reports whether the column's type has a length, as the
// strings and bytes do.
func (c *Column) VariableLength() bool {
	switch c.Type {
	case typeVarchar, typeVarString, typeString, typeTinyBlob, typeMediumBlob, typeLongBlob, typeBlob, typeJSON:
		return true
	}
	return false
}

// PrecisionScale is a DECIMAL column's precision and scale.
func (c *Column) PrecisionScale() (precision, scale int64, ok bool) {
	if c.Type != typeNewDecimal && c.Type != typeDecimal {
		return 0, 0, false
	}
	precision = int64(c.Length)
	if c.Decimals > 0 {
		precision--
	}
	if !c.Unsigned() {
		precision--
	}
	return precision, int64(c.Decimals), true
}

// ScanType is the Go type a database/sql driver.Value of the column has.
func (c *Column) ScanType() reflect.Type {
	nullable := c.Nullable()
	switch {
	case isInteger(c.Type) && nullable:
		return reflect.TypeFor[sql.NullInt64]()
	case isInteger(c.Type):
		return reflect.TypeFor[int64]()
	case (c.Type == typeFloat || c.Type == typeDouble) && nullable:
		return reflect.TypeFor[sql.NullFloat64]()
	case c.Type == typeFloat || c.Type == typeDouble:
		return reflect.TypeFor[float64]()
	case isDate(c.Type) && nullable:
		return reflect.TypeFor[sql.NullTime]()
	case isDate(c.Type):
		return reflect.TypeFor[time.Time]()
	}
	return reflect.TypeFor[sql.RawBytes]()
}

func isBlob(t byte) bool {
	return t == typeTinyBlob || t == typeMediumBlob || t == typeLongBlob || t == typeBlob
}

func isInteger(t byte) bool {
	switch t {
	case typeTiny, typeShort, typeYear, typeLong, typeInt24, typeLongLong:
		return true
	}
	return false
}

func isNumeric(t byte) bool {
	return isInteger(t) || t == typeFloat || t == typeDouble || t == typeDecimal || t == typeNewDecimal
}

func isDate(t byte) bool {
	return t == typeDate || t == typeDateTime || t == typeTimestamp || t == typeNewDate
}
