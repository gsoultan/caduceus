// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"fmt"
	"math"
)

// span is where one value of a row lies: buf[mark+off:mark+end] for a value
// read in place, arena[off:end] for one gathered from chunks.
type span struct {
	off, end int32
	where    uint8
}

const (
	inNull uint8 = iota
	inBuf
	inArena
)

// readValue reads one value of col, TYPE_VARBYTE, off the reply.
func (c *Conn) readValue(col *Column, arena *[]byte) (span, error) {
	if col.plp {
		return c.readPLP(arena)
	}
	if col.text {
		return c.readText()
	}
	switch col.Type {
	case typeNull:
		return span{}, nil
	case typeInt1, typeBit, typeInt2, typeInt4, typeInt8, typeFlt4, typeFlt8,
		typeMoney, typeMoney4, typeDateTime, typeDateTim4:
		return c.spanOf(col.Size)
	case typeBigVarBinary, typeBigBinary, typeBigVarChar, typeBigChar, typeNVarChar, typeNChar:
		n, err := c.u16()
		if err != nil || n == 0xffff {
			return span{}, err
		}
		return c.spanOf(int(n))
	case typeVariant:
		n, err := c.u32()
		if err != nil || n == 0 {
			return span{}, err
		}
		return c.spanOf(int(n))
	}
	n, err := c.u8()
	if err != nil || n == 0 {
		return span{}, err
	}
	return c.spanOf(int(n))
}

// spanOf takes the next n bytes as a value.
func (c *Conn) spanOf(n int) (span, error) {
	if n > c.maxValue {
		return span{}, c.tooLarge(int64(n))
	}
	off := c.r - c.mark
	if off+n > math.MaxInt32 {
		return span{}, c.rowTooLarge()
	}
	if err := c.fill(n); err != nil {
		return span{}, err
	}
	c.r += n
	return span{off: int32(off), end: int32(off + n), where: inBuf}, nil
}

// rowTooLarge fails a row whose values add up past what a span can address,
// 2 GiB, which would otherwise wrap a span's offsets negative.
func (c *Conn) rowTooLarge() error {
	return c.fail(fmt.Errorf("mssql: a row of more than %d bytes", math.MaxInt32))
}

func (c *Conn) tooLarge(n int64) error {
	return c.fail(fmt.Errorf("mssql: a value of %d bytes exceeds MaxValueSize, %d", n, c.maxValue))
}

// readPLP reads a value sent in chunks into the arena.
func (c *Conn) readPLP(arena *[]byte) (span, error) {
	total, err := c.u64()
	if err != nil || total == plpNull {
		return span{}, err
	}
	if total != plpUnknown && total > uint64(c.maxValue) {
		return span{}, c.tooLarge(int64(min(total, 1<<62)))
	}
	start := len(*arena)
	for {
		n, err := c.u32()
		if err != nil {
			return span{}, err
		}
		if n == 0 {
			break
		}
		if int64(len(*arena)-start)+int64(n) > int64(c.maxValue) {
			return span{}, c.tooLarge(int64(len(*arena)-start) + int64(n))
		}
		if int64(len(*arena))+int64(n) > math.MaxInt32 {
			return span{}, c.rowTooLarge()
		}
		if err := c.fill(int(n)); err != nil {
			return span{}, err
		}
		*arena = append(*arena, c.buf[c.r:c.r+int(n)]...)
		c.r += int(n)
	}
	return span{off: int32(start), end: int32(len(*arena)), where: inArena}, nil
}

// readText reads a text, ntext or image value: a text pointer and timestamp,
// which the driver has no use for, then the value.
func (c *Conn) readText() (span, error) {
	n, err := c.u8()
	if err != nil || n == 0 {
		return span{}, err
	}
	if err := c.skip(int(n) + 8); err != nil {
		return span{}, err
	}
	size, err := c.u32()
	if err != nil {
		return span{}, err
	}
	if int64(size) > int64(c.maxValue) {
		return span{}, c.tooLarge(int64(size))
	}
	return c.spanOf(int(size))
}
