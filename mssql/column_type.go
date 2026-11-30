// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"math"
	"reflect"
	"time"
)

// DatabaseTypeName is the column's type as SQL Server names it, upper case:
// INT, NVARCHAR, DATETIME2 and so on.
func (c *Column) DatabaseTypeName() string {
	if c.UserType == 0x50 {
		return "TIMESTAMP"
	}
	switch c.Type {
	case typeInt1:
		return "TINYINT"
	case typeInt2:
		return "SMALLINT"
	case typeInt4:
		return "INT"
	case typeInt8:
		return "BIGINT"
	case typeIntN:
		return [...]string{1: "TINYINT", 2: "SMALLINT", 4: "INT", 8: "BIGINT"}[min(max(c.Size, 0), 8)]
	case typeBit, typeBitN:
		return "BIT"
	case typeFlt4:
		return "REAL"
	case typeFlt8:
		return "FLOAT"
	case typeFltN:
		if c.Size == 4 {
			return "REAL"
		}
		return "FLOAT"
	case typeMoney4:
		return "SMALLMONEY"
	case typeMoney:
		return "MONEY"
	case typeMoneyN:
		if c.Size == 4 {
			return "SMALLMONEY"
		}
		return "MONEY"
	case typeDateTim4:
		return "SMALLDATETIME"
	case typeDateTime:
		return "DATETIME"
	case typeDateTimeN:
		if c.Size == 4 {
			return "SMALLDATETIME"
		}
		return "DATETIME"
	case typeDecimal, typeDecimalN:
		return "DECIMAL"
	case typeNumeric, typeNumericN:
		return "NUMERIC"
	case typeDateN:
		return "DATE"
	case typeTimeN:
		return "TIME"
	case typeDateTime2N:
		return "DATETIME2"
	case typeDateTimeOffN:
		return "DATETIMEOFFSET"
	case typeBigVarChar, typeVarChar:
		return "VARCHAR"
	case typeBigChar, typeChar:
		return "CHAR"
	case typeNVarChar:
		return "NVARCHAR"
	case typeNChar:
		return "NCHAR"
	case typeText:
		return "TEXT"
	case typeNText:
		return "NTEXT"
	case typeBigVarBinary, typeVarBinary:
		return "VARBINARY"
	case typeBigBinary, typeBinary:
		return "BINARY"
	case typeImage:
		return "IMAGE"
	case typeGUID:
		return "UNIQUEIDENTIFIER"
	case typeXML:
		return "XML"
	case typeUDT:
		return "UDT"
	case typeVariant:
		return "SQL_VARIANT"
	}
	return ""
}

// Length is a variable-length column's length in characters for text and
// bytes for binary, math.MaxInt64 for the (max) types; ok is false for the
// rest.
func (c *Column) Length() (length int64, ok bool) {
	switch c.kind {
	case kindChar, kindNChar, kindBinary:
	default:
		return 0, false
	}
	if c.plp || c.text {
		return math.MaxInt64, true
	}
	if c.kind == kindNChar {
		return int64(c.Size / 2), true
	}
	return int64(c.Size), true
}

// PrecisionScale is a decimal's precision and scale; ok is false for any other
// type.
func (c *Column) PrecisionScale() (precision, scale int64, ok bool) {
	if c.kind != kindDecimal {
		return 0, 0, false
	}
	return int64(c.Precision), int64(c.Scale), true
}

var (
	typeInt64   = reflect.TypeFor[int64]()
	typeFloat64 = reflect.TypeFor[float64]()
	typeFloat32 = reflect.TypeFor[float32]()
	typeBool    = reflect.TypeFor[bool]()
	typeString  = reflect.TypeFor[string]()
	typeBytes   = reflect.TypeFor[[]byte]()
	typeTime    = reflect.TypeFor[time.Time]()
	typeAny     = reflect.TypeFor[any]()
)

// ScanType is the Go type Scan into *any produces for the column.
func (c *Column) ScanType() reflect.Type {
	switch c.kind {
	case kindInt:
		return typeInt64
	case kindBit:
		return typeBool
	case kindFloat:
		if c.Size == 4 {
			return typeFloat32
		}
		return typeFloat64
	case kindDateTime, kindDate, kindTime, kindDateTime2, kindDateTimeOffset:
		return typeTime
	case kindChar, kindNChar, kindMoney, kindDecimal:
		return typeString
	case kindBinary, kindGUID:
		return typeBytes
	}
	return typeAny
}
