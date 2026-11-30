// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"fmt"
)

// Column describes one column of a result.
type Column struct {
	Name string
	// Type is the TDS type code, such as 0x26 for an integer that may be
	// NULL or 0xe7 for nvarchar.
	Type byte
	// Size is the type's length in bytes, its maximum for a variable one;
	// for an integer, float or money that may be NULL, the width of this
	// column's values.
	Size int
	// Precision and Scale are a decimal's, and Scale the fractional digits
	// of time, datetime2 and datetimeoffset.
	Precision, Scale byte
	// Flags are the column's flags: 0x0001 nullable, and the rest the
	// protocol documents.
	Flags uint16
	// UserType is the user type id; 0x0050 marks a timestamp (rowversion).
	UserType uint32

	collation collation
	kind      kind
	// plp is set for the (max) types, xml and CLR types, whose values come
	// in chunks.
	plp bool
	// text is set for text, ntext and image, whose values carry a text
	// pointer first.
	text bool
}

// Nullable reports whether the column may hold NULL.
func (c *Column) Nullable() bool { return c.Flags&0x0001 != 0 }

// readTypeInfo reads a TYPE_INFO into col: everything but the name.
func (c *Conn) readTypeInfo(col *Column) error {
	typ, err := c.u8()
	if err != nil {
		return err
	}
	col.Type = typ
	switch typ {
	case typeNull:
	case typeInt1, typeBit:
		col.Size = 1
	case typeInt2:
		col.Size = 2
	case typeInt4, typeDateTim4, typeFlt4, typeMoney4:
		col.Size = 4
	case typeMoney, typeDateTime, typeFlt8, typeInt8:
		col.Size = 8
	case typeGUID, typeIntN, typeBitN, typeFltN, typeMoneyN, typeDateTimeN:
		n, err := c.u8()
		col.Size = int(n)
		return err
	case typeDecimalN, typeNumericN, typeDecimal, typeNumeric:
		b, err := c.next(3)
		if err != nil {
			return err
		}
		col.Size, col.Precision, col.Scale = int(b[0]), b[1], b[2]
	case typeDateN:
		col.Size = 3
	case typeTimeN, typeDateTime2N, typeDateTimeOffN:
		scale, err := c.u8()
		col.Scale = scale
		return err
	case typeBigVarBinary, typeBigBinary, typeBigVarChar, typeBigChar, typeNVarChar, typeNChar:
		return c.readShortLen(col)
	case typeText, typeNText, typeImage:
		return c.readLongLen(col)
	case typeXML:
		col.plp = true
		present, err := c.u8()
		if err != nil || present == 0 {
			return err
		}
		for _, read := range []func() (string, error){c.bVarChar, c.bVarChar, c.usVarChar} {
			if _, err := read(); err != nil {
				return err
			}
		}
	case typeUDT:
		col.plp = true
		if _, err := c.u16(); err != nil {
			return err
		}
		for _, read := range []func() (string, error){c.bVarChar, c.bVarChar, c.bVarChar, c.usVarChar} {
			if _, err := read(); err != nil {
				return err
			}
		}
	case typeVariant:
		n, err := c.u32()
		col.Size = int(n)
		return err
	default:
		return c.fail(fmt.Errorf("mssql: unknown data type 0x%02x: %w", typ, ErrMalformed))
	}
	return nil
}

func (c *Conn) readShortLen(col *Column) error {
	n, err := c.u16()
	if err != nil {
		return err
	}
	col.Size = int(n)
	col.plp = n == 0xffff
	switch col.Type {
	case typeBigVarChar, typeBigChar, typeNVarChar, typeNChar:
		b, err := c.next(5)
		if err != nil {
			return err
		}
		col.collation = parseCollation(b)
	}
	return nil
}

func (c *Conn) readLongLen(col *Column) error {
	n, err := c.u32()
	if err != nil {
		return err
	}
	col.Size = int(n)
	col.text = true
	if col.Type != typeImage {
		b, err := c.next(5)
		if err != nil {
			return err
		}
		col.collation = parseCollation(b)
	}
	// The table's name, in parts.
	parts, err := c.u8()
	if err != nil {
		return err
	}
	for range parts {
		if _, err := c.usVarChar(); err != nil {
			return err
		}
	}
	return nil
}

// parseColumns reads a COLMETADATA token's body.
func (c *Conn) parseColumns() ([]Column, error) {
	n, err := c.u16()
	if err != nil {
		return nil, err
	}
	if n == 0xffff {
		return nil, nil
	}
	columns := make([]Column, n)
	for i := range columns {
		col := &columns[i]
		b, err := c.next(6)
		if err != nil {
			return nil, err
		}
		col.UserType = binary.LittleEndian.Uint32(b)
		col.Flags = binary.LittleEndian.Uint16(b[4:])
		if err := c.readTypeInfo(col); err != nil {
			return nil, err
		}
		if col.Name, err = c.bVarChar(); err != nil {
			return nil, err
		}
		col.kind = kindOf(col)
	}
	return columns, nil
}
