// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"encoding/binary"
	"fmt"
)

// offsets are an Array's or a Map's: for each value, where its elements end
// in the column of elements, cumulative.
type offsets struct {
	off int
}

// read reads rows offsets and returns how many elements they cover, which it
// checks never go back.
func (o *offsets) read(c *Conn, rows int) (int, error) {
	n := rows * 8
	if err := c.fill(n); err != nil {
		return 0, err
	}
	o.off = c.r - c.pin
	p := c.buf[c.r : c.r+n]
	c.r += n
	var last uint64
	for i := 0; i < n; i += 8 {
		v := binary.LittleEndian.Uint64(p[i:])
		if v < last {
			return 0, c.fail(fmt.Errorf("clickhouse: array offsets go back: %w", ErrMalformed))
		}
		last = v
	}
	if last > uint64(c.maxBlock) {
		return 0, c.fail(fmt.Errorf("clickhouse: %d array elements: %w", last, ErrMalformed))
	}
	return int(last), nil
}

// bounds are value i's elements, from and to.
func (o *offsets) bounds(b []byte, i int) (from, to int) {
	if i > 0 {
		from = int(binary.LittleEndian.Uint64(b[o.off+(i-1)*8:]))
	}
	return from, int(binary.LittleEndian.Uint64(b[o.off+i*8:]))
}
