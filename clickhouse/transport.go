// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
)

const (
	inBufferSize  = 64 << 10
	maxIdleBuffer = 4 << 20
	// minRead is the least room a read off the socket is given, so that a
	// large block is not read a few bytes at a time.
	minRead = 32 << 10
)

// fill makes buf[r:w] hold at least n bytes, reading until it does.
func (c *Conn) fill(n int) error {
	if c.w-c.r >= n {
		return nil
	}
	return c.more(n)
}

func (c *Conn) more(n int) error {
	if c.frames {
		return c.moreFrames(n)
	}
	keep := c.r
	if c.pin >= 0 {
		keep = c.pin
	}
	if c.w-keep+n > c.maxBlock+inBufferSize {
		return c.fail(fmt.Errorf("clickhouse: a block is larger than MaxBlockSize, %d bytes", c.maxBlock))
	}
	if len(c.buf)-c.w < max(n-(c.w-c.r), minRead) {
		c.makeRoom(keep, n)
	}
	for c.w-c.r < n {
		m, err := c.netConn.Read(c.buf[c.w:])
		c.w += m
		if err != nil {
			if c.w-c.r >= n {
				return nil
			}
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return c.fail(err)
		}
	}
	return nil
}

// makeRoom moves buf[keep:w] to the front, into a larger buffer if that
// leaves too little room behind w.
func (c *Conn) makeRoom(keep, n int) {
	kept := c.w - keep
	need := kept + max(n-(c.w-c.r), minRead)
	buf := c.buf
	if len(buf) < need {
		buf = make([]byte, max(need, 2*len(buf)))
	}
	copy(buf, c.buf[keep:c.w])
	c.r -= keep
	c.w = kept
	if c.pin >= 0 {
		c.pin = 0
	}
	c.buf = buf
}

// idle gives back a buffer a large result grew, once nothing is left in it.
func (c *Conn) idle() {
	if len(c.buf) > maxIdleBuffer && c.r == c.w {
		c.buf, c.r, c.w = make([]byte, inBufferSize), 0, 0
	}
}

// next returns the next n bytes, valid until the next read unless a block is
// pinned.
func (c *Conn) next(n int) ([]byte, error) {
	if err := c.fill(n); err != nil {
		return nil, err
	}
	b := c.buf[c.r : c.r+n : c.r+n]
	c.r += n
	return b, nil
}

// skip passes over n bytes.
func (c *Conn) skip(n int) error {
	_, err := c.next(n)
	return err
}

func (c *Conn) uvarint() (uint64, error) {
	if c.w-c.r >= binary.MaxVarintLen64 {
		v, n := binary.Uvarint(c.buf[c.r:c.w])
		if n <= 0 {
			return 0, c.fail(ErrMalformed)
		}
		c.r += n
		return v, nil
	}
	var v uint64
	for shift := uint(0); shift < 64; shift += 7 {
		if err := c.fill(1); err != nil {
			return 0, err
		}
		b := c.buf[c.r]
		c.r++
		v |= uint64(b&0x7f) << shift
		if b < 0x80 {
			return v, nil
		}
	}
	return 0, c.fail(ErrMalformed)
}

// count reads a uvarint that counts something, bounded by limit.
func (c *Conn) count(limit int) (int, error) {
	v, err := c.uvarint()
	if err != nil {
		return 0, err
	}
	if v > uint64(limit) {
		return 0, c.fail(fmt.Errorf("clickhouse: a count of %d is out of bounds: %w", v, ErrMalformed))
	}
	return int(v), nil
}

// bytes reads a string's bytes, valid until the next read.
func (c *Conn) bytes() ([]byte, error) {
	n, err := c.count(c.maxBlock)
	if err != nil {
		return nil, err
	}
	return c.next(n)
}

func (c *Conn) string() (string, error) {
	b, err := c.bytes()
	return string(b), err
}

func (c *Conn) byte() (byte, error) {
	if err := c.fill(1); err != nil {
		return 0, err
	}
	b := c.buf[c.r]
	c.r++
	return b, nil
}

func (c *Conn) uint32() (uint32, error) {
	b, err := c.next(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

func (c *Conn) uint64() (uint64, error) {
	b, err := c.next(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

// send writes wbuf.
func (c *Conn) send() error {
	if _, err := c.netConn.Write(c.wbuf); err != nil {
		return c.fail(err)
	}
	c.wbuf = c.wbuf[:0]
	if cap(c.wbuf) > maxIdleBuffer {
		c.wbuf = make([]byte, 0, inBufferSize)
	}
	return nil
}

func appendUvarint(b []byte, v uint64) []byte { return binary.AppendUvarint(b, v) }

func appendString(b []byte, s string) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

func appendBytes(b []byte, s []byte) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

func appendUint32(b []byte, v uint32) []byte { return binary.LittleEndian.AppendUint32(b, v) }

func appendUint64(b []byte, v uint64) []byte { return binary.LittleEndian.AppendUint64(b, v) }

func appendFloat64(b []byte, v float64) []byte { return appendUint64(b, math.Float64bits(v)) }
