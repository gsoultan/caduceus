// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import "reflect"

// nullableColumn is a Nullable column: a byte for each value, 1 for NULL,
// then the values, a NULL one zero.
type nullableColumn struct {
	inner column
	// off is where the null map begins in the block.
	off int
}

func (col *nullableColumn) prefix(c *Conn) error { return col.inner.prefix(c) }

func (col *nullableColumn) read(c *Conn, rows int) error {
	if err := c.fill(rows); err != nil {
		return err
	}
	col.off = c.r - c.pin
	c.r += rows
	return col.inner.read(c, rows)
}

func (col *nullableColumn) isNull(b []byte, i int) bool { return b[col.off+i] != 0 }

func (col *nullableColumn) scan(b []byte, i int, dest any) (bool, error) {
	return col.inner.scan(b, i, dest)
}

func (col *nullableColumn) value(b []byte, i int) any { return col.inner.value(b, i) }

func (col *nullableColumn) scanType() reflect.Type { return reflect.PointerTo(col.inner.scanType()) }
