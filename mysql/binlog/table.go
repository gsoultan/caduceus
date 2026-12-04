// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import "encoding/binary"

// Table is a table as a table map event describes it.
type Table struct {
	ID      uint64
	Schema  string
	Name    string
	Columns []Column
	Flags   uint16
	// PrimaryKey is the positions of the primary key's columns, when the
	// stream says (binlog_row_metadata FULL).
	PrimaryKey []int
	// FullMetadata reports whether the stream named the columns.
	FullMetadata bool
}

// Column is one column of a Table.
type Column struct {
	// Name is empty unless binlog_row_metadata is FULL.
	Name string
	// Type is the type the values are written in: for CHAR, ENUM and SET,
	// which the log writes as TypeString, the real one.
	Type ColumnType
	// Meta is the type's metadata: a length, a precision and scale, or a
	// fractional second precision.
	Meta     uint16
	Nullable bool
	// Unsigned is set for an unsigned integer, decimal or float, when the
	// stream says so (MySQL 8.0.1 and MariaDB 10.5 and later).
	Unsigned bool
	// Collation is the collation id of a character column, when the stream
	// says, else 0. 63 is binary: bytes, not text.
	Collation uint64
	// EnumValues and SetValues are the labels of an ENUM or SET, when
	// binlog_row_metadata is FULL.
	EnumValues, SetValues []string
	// GeometryType is a spatial column's subtype, when the stream says.
	GeometryType uint64
	// Invisible is set for a column hidden from SELECT *, when the stream says.
	Invisible bool
}

// binaryCollation is the collation of bytes rather than text.
const binaryCollation = 63

// ColumnNames returns the columns' names, which are empty unless the stream
// carried them.
func (t *Table) ColumnNames() []string {
	names := make([]string, len(t.Columns))
	for i := range t.Columns {
		names[i] = t.Columns[i].Name
	}
	return names
}

// Map returns a row's values by column name, leaving out columns the row
// image did not carry. It needs the names: ok is false without them.
func (t *Table) Map(values []any) (m map[string]any, ok bool) {
	if !t.FullMetadata || values == nil || len(values) != len(t.Columns) {
		return nil, false
	}
	m = make(map[string]any, len(values))
	for i, v := range values {
		if v != Missing {
			m[t.Columns[i].Name] = v
		}
	}
	return m, true
}

// Optional metadata types, at the end of a table map.
const (
	metaSignedness          = 1
	metaDefaultCharset      = 2
	metaColumnCharset       = 3
	metaColumnName          = 4
	metaSetStrValue         = 5
	metaEnumStrValue        = 6
	metaGeometryType        = 7
	metaSimplePrimaryKey    = 8
	metaPrimaryKeyPrefix    = 9
	metaEnumSetDefaultCS    = 10
	metaEnumSetColumnCS     = 11
	metaColumnVisibility    = 12
	maxTableMapColumnsCheck = 1 << 16
)

// parseTableMap reads a table map event's body after the common header.
func parseTableMap(body []byte, idLen int) (*Table, bool) {
	r := reader{b: body}
	t := &Table{ID: r.uint(idLen), Flags: r.u16()}
	t.Schema = string(r.take(int(r.u8())))
	r.u8()
	t.Name = string(r.take(int(r.u8())))
	r.u8()
	n := r.count(1)
	if r.bad || n > maxTableMapColumnsCheck {
		return nil, false
	}
	types := r.take(n)
	meta := reader{b: r.lenencBytes()}
	nulls := r.take((n + 7) / 8)
	if r.bad {
		return nil, false
	}
	t.Columns = make([]Column, n)
	for i := range t.Columns {
		c := &t.Columns[i]
		c.Type = ColumnType(types[i])
		switch c.Type.metaLength() {
		case 1:
			c.Meta = uint16(meta.u8())
		case 2:
			p := meta.take(2)
			if p == nil {
				return nil, false
			}
			if c.Type == TypeString || c.Type == TypeEnum || c.Type == TypeSet {
				// Big-endian, the real type in the first byte, with
				// two bits of a long CHAR's length folded into it.
				c.Meta = uint16(p[0])<<8 | uint16(p[1])
				c.Type, c.Meta = stringType(c.Meta)
			} else {
				c.Meta = binary.LittleEndian.Uint16(p)
			}
		}
		c.Nullable = nulls[i/8]&(1<<(i%8)) != 0
	}
	if meta.bad {
		return nil, false
	}
	if !parseOptionalMetadata(t, r.rest()) {
		return nil, false
	}
	return t, true
}

// stringType unpacks a TypeString column's metadata into its real type, and
// for CHAR its length in bytes, for ENUM and SET their storage size.
func stringType(meta uint16) (ColumnType, uint16) {
	b0, b1 := byte(meta>>8), byte(meta)
	if b0&0x30 != 0x30 {
		return ColumnType(b0 | 0x30), uint16(b1) | uint16((b0&0x30)^0x30)<<4
	}
	return ColumnType(b0), uint16(b1)
}

func parseOptionalMetadata(t *Table, b []byte) bool {
	r := reader{b: b}
	for len(r.b) > 0 {
		kind := r.u8()
		field := reader{b: r.lenencBytes()}
		if r.bad {
			return false
		}
		switch kind {
		case metaSignedness:
			bit := 0
			for i := range t.Columns {
				if !t.Columns[i].Type.numeric() {
					continue
				}
				if bit/8 >= len(field.b) {
					return false
				}
				t.Columns[i].Unsigned = field.b[bit/8]&(0x80>>(bit%8)) != 0
				bit++
			}
		case metaDefaultCharset, metaEnumSetDefaultCS:
			def := field.lenenc()
			want := t.isCharacter
			if kind == metaEnumSetDefaultCS {
				want = t.isEnumOrSet
			}
			for i := range t.Columns {
				if want(i) {
					t.Columns[i].Collation = def
				}
			}
			// The exceptions name a column by its place among
			// the columns the field covers.
			var covered []int
			for i := range t.Columns {
				if want(i) {
					covered = append(covered, i)
				}
			}
			for len(field.b) > 0 && !field.bad {
				i, cs := field.lenenc(), field.lenenc()
				if i >= uint64(len(covered)) {
					return false
				}
				t.Columns[covered[i]].Collation = cs
			}
		case metaColumnCharset, metaEnumSetColumnCS:
			want := t.isCharacter
			if kind == metaEnumSetColumnCS {
				want = t.isEnumOrSet
			}
			for i := range t.Columns {
				if want(i) {
					t.Columns[i].Collation = field.lenenc()
				}
			}
		case metaColumnName:
			for i := range t.Columns {
				t.Columns[i].Name = string(field.take(int(field.lenenc())))
			}
			t.FullMetadata = !field.bad
		case metaSetStrValue, metaEnumStrValue:
			want := TypeEnum
			if kind == metaSetStrValue {
				want = TypeSet
			}
			for i := range t.Columns {
				if t.Columns[i].Type != want {
					continue
				}
				n := field.count(1)
				labels := make([]string, n)
				for j := range labels {
					labels[j] = string(field.take(int(field.lenenc())))
				}
				if want == TypeEnum {
					t.Columns[i].EnumValues = labels
				} else {
					t.Columns[i].SetValues = labels
				}
			}
		case metaGeometryType:
			for i := range t.Columns {
				if t.Columns[i].Type == TypeGeometry {
					t.Columns[i].GeometryType = field.lenenc()
				}
			}
		case metaSimplePrimaryKey:
			for len(field.b) > 0 && !field.bad {
				i := field.lenenc()
				if i >= uint64(len(t.Columns)) {
					return false
				}
				t.PrimaryKey = append(t.PrimaryKey, int(i))
			}
		case metaPrimaryKeyPrefix:
			for len(field.b) > 0 && !field.bad {
				i := field.lenenc()
				field.lenenc() // the prefix length
				if i >= uint64(len(t.Columns)) {
					return false
				}
				t.PrimaryKey = append(t.PrimaryKey, int(i))
			}
		case metaColumnVisibility:
			for i := range t.Columns {
				if i/8 >= len(field.b) {
					return false
				}
				t.Columns[i].Invisible = field.b[i/8]&(0x80>>(i%8)) == 0
			}
		}
		// Types this decoder does not know are skipped: the format is
		// built to be read that way.
		if field.bad {
			return false
		}
	}
	return true
}

func (t *Table) isCharacter(i int) bool { return t.Columns[i].Type.character() }

func (t *Table) isEnumOrSet(i int) bool {
	return t.Columns[i].Type == TypeEnum || t.Columns[i].Type == TypeSet
}
