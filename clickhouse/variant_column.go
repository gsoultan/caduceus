// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"reflect"
)

// nullDiscriminator is the discriminator of a NULL value of a Variant.
const nullDiscriminator = 255

// variantColumn is a Variant column: a mode, the element types' prefixes, a
// discriminator byte for each value naming the type it holds (255 for NULL),
// then, for each type in turn, the values of that type, packed.
type variantColumn struct {
	elems []column
	// off is where the discriminators begin in the block.
	off int
	// local is each value's index among the values of its type.
	local []int32
	// counts is reused to count each type's values.
	counts []int
}

func (col *variantColumn) prefix(c *Conn) error {
	mode, err := c.uint64()
	if err != nil {
		return err
	}
	if mode != 0 {
		// The compact mode is MergeTree's; the server sends the basic one.
		return c.fail(fmt.Errorf("clickhouse: Variant discriminators in mode %d: %w", mode, ErrMalformed))
	}
	for _, e := range col.elems {
		if err := e.prefix(c); err != nil {
			return err
		}
	}
	return nil
}

func (col *variantColumn) read(c *Conn, rows int) error {
	if err := c.fill(rows); err != nil {
		return err
	}
	col.off = c.r - c.pin
	discriminators := c.buf[c.r : c.r+rows]
	c.r += rows
	if cap(col.counts) < len(col.elems) {
		col.counts = make([]int, len(col.elems))
	}
	counts := col.counts[:len(col.elems)]
	clear(counts)
	local := col.local[:0]
	if cap(local) < rows {
		local = make([]int32, 0, rows)
	}
	for _, d := range discriminators {
		switch {
		case d == nullDiscriminator:
			local = append(local, -1)
		case int(d) < len(counts):
			local = append(local, int32(counts[d]))
			counts[d]++
		default:
			return c.fail(fmt.Errorf("clickhouse: Variant discriminator %d of %d types: %w", d, len(counts), ErrMalformed))
		}
	}
	col.local = local
	for k, e := range col.elems {
		if err := e.read(c, counts[k]); err != nil {
			return err
		}
	}
	return nil
}

// at returns the column and index that value i lies in.
func (col *variantColumn) at(b []byte, i int) (column, int) {
	return col.elems[b[col.off+i]], int(col.local[i])
}

func (col *variantColumn) isNull(b []byte, i int) bool {
	if b[col.off+i] == nullDiscriminator {
		return true
	}
	e, j := col.at(b, i)
	return e.isNull(b, j)
}

func (col *variantColumn) scan(b []byte, i int, dest any) (bool, error) {
	e, j := col.at(b, i)
	return true, scanInto(e, b, j, dest)
}

func (col *variantColumn) value(b []byte, i int) any {
	e, j := col.at(b, i)
	if e.isNull(b, j) {
		return nil
	}
	return e.value(b, j)
}

func (col *variantColumn) scanType() reflect.Type { return typeAny }
