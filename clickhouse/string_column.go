// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"encoding/binary"
	"reflect"
)

// stringColumn is a String column: each value its length, a uvarint, then
// its bytes.
type stringColumn struct {
	noPrefix
	notNull
	// spans are each value's offset in the block, in the high 32 bits, and
	// length, in the low.
	spans []uint64
}

func (col *stringColumn) read(c *Conn, rows int) error {
	// The spans grow as the values arrive, rather than all at once for the
	// rows the block claims: a hostile server's claim of a billion rows
	// would otherwise cost 8 GB before a byte of them came.
	spans := col.spans[:0]
	if cap(spans) < rows {
		spans = make([]uint64, 0, min(rows, 1<<16))
	}
	for range rows {
		var n uint64
		if c.w-c.r >= binary.MaxVarintLen64 {
			if b := c.buf[c.r]; b < 0x80 {
				n = uint64(b)
				c.r++
			} else {
				v, k := binary.Uvarint(c.buf[c.r:c.w])
				if k <= 0 {
					return c.fail(ErrMalformed)
				}
				n = v
				c.r += k
			}
		} else {
			v, err := c.uvarint()
			if err != nil {
				return err
			}
			n = v
		}
		if n > uint64(c.maxBlock) {
			return c.fail(ErrMalformed)
		}
		if c.w-c.r < int(n) {
			if err := c.fill(int(n)); err != nil {
				return err
			}
		}
		spans = append(spans, uint64(c.r-c.pin)<<32|n)
		c.r += int(n)
	}
	col.spans = spans
	return nil
}

func (col *stringColumn) bytes(b []byte, i int) []byte {
	s := col.spans[i]
	from := int(s >> 32)
	to := from + int(uint32(s))
	return b[from:to:to]
}

func (col *stringColumn) scan(b []byte, i int, dest any) (bool, error) {
	return scanBytes(col.bytes(b, i), dest)
}

func (col *stringColumn) value(b []byte, i int) any { return string(col.bytes(b, i)) }

func (col *stringColumn) scanType() reflect.Type { return typeString }
