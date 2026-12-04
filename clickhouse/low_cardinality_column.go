// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
)

// lowCardinalityColumn is a LowCardinality column: a dictionary of the
// distinct values, then each value's index in it. A LowCardinality of a
// Nullable keeps NULL at index 0 of a dictionary of the type inside.
type lowCardinalityColumn struct {
	dict     column
	nullable bool
	// off is where the indexes begin in the block; width is an index's.
	off   int
	width int
}

// The flags of a LowCardinality column's index serialization.
const (
	lcIndexTypeMask        = 0xff
	lcNeedGlobalDictionary = 1 << 8
	lcHasAdditionalKeys    = 1 << 9
	lcSharedDictionaries   = 1
)

func newLowCardinality(c *Conn, t *typeInfo) (column, error) {
	if len(t.elems) != 1 {
		return nil, fmt.Errorf("clickhouse: type %q is malformed", t.text)
	}
	elem, nullable := t.elems[0], false
	if elem.base == "Nullable" && len(elem.elems) == 1 {
		elem, nullable = elem.elems[0], true
	}
	dict, err := newColumn(c, elem)
	if err != nil {
		return nil, err
	}
	return &lowCardinalityColumn{dict: dict, nullable: nullable}, nil
}

func (col *lowCardinalityColumn) prefix(c *Conn) error {
	version, err := c.uint64()
	if err != nil {
		return err
	}
	if version != lcSharedDictionaries {
		return c.fail(fmt.Errorf("clickhouse: LowCardinality serialization version %d: %w", version, ErrMalformed))
	}
	return nil
}

func (col *lowCardinalityColumn) read(c *Conn, rows int) error {
	flags, err := c.uint64()
	if err != nil {
		return err
	}
	if flags&lcNeedGlobalDictionary != 0 || flags&lcHasAdditionalKeys == 0 {
		return c.fail(fmt.Errorf("clickhouse: LowCardinality without its own dictionary: %w", ErrMalformed))
	}
	col.width = 1 << (flags & lcIndexTypeMask)
	if col.width > 8 {
		return c.fail(ErrMalformed)
	}
	keys, err := c.uint64()
	if err != nil {
		return err
	}
	if keys > uint64(c.maxBlock) {
		return c.fail(ErrMalformed)
	}
	if err := col.dict.read(c, int(keys)); err != nil {
		return err
	}
	n, err := c.uint64()
	if err != nil {
		return err
	}
	if n != uint64(rows) {
		return c.fail(fmt.Errorf("clickhouse: LowCardinality of %d rows in a block of %d: %w", n, rows, ErrMalformed))
	}
	if err := c.fill(rows * col.width); err != nil {
		return err
	}
	col.off = c.r - c.pin
	// Every index must name a key, which checking now spares every scan.
	for i := range rows {
		if col.indexIn(c.buf[c.pin:], i) >= int(keys) {
			return c.fail(fmt.Errorf("clickhouse: LowCardinality index out of its dictionary: %w", ErrMalformed))
		}
	}
	c.r += rows * col.width
	return nil
}

func (col *lowCardinalityColumn) indexIn(b []byte, i int) int {
	p := b[col.off+i*col.width:]
	switch col.width {
	case 1:
		return int(p[0])
	case 2:
		return int(binary.LittleEndian.Uint16(p))
	case 4:
		return int(binary.LittleEndian.Uint32(p))
	}
	// Clamped to what an int holds, which on 32-bit platforms is far less
	// than an index can say; no dictionary is that large, so it is never
	// found and reads as out of range.
	v := binary.LittleEndian.Uint64(p)
	if v > math.MaxInt {
		return math.MaxInt
	}
	return int(v)
}

func (col *lowCardinalityColumn) isNull(b []byte, i int) bool {
	return col.nullable && col.indexIn(b, i) == 0
}

func (col *lowCardinalityColumn) scan(b []byte, i int, dest any) (bool, error) {
	return col.dict.scan(b, col.indexIn(b, i), dest)
}

func (col *lowCardinalityColumn) value(b []byte, i int) any {
	return col.dict.value(b, col.indexIn(b, i))
}

func (col *lowCardinalityColumn) scanType() reflect.Type {
	if col.nullable {
		return reflect.PointerTo(col.dict.scanType())
	}
	return col.dict.scanType()
}
