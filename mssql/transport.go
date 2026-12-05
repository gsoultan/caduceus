// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"fmt"
	"io"
)

const (
	inBufferSize  = 64 << 10
	maxIdleBuffer = 1 << 20
)

// startReading begins reading a reply message.
func (c *Conn) startReading() {
	c.eom = false
	c.reading = true
	if len(c.buf) > maxIdleBuffer && c.r == c.w {
		c.buf, c.r, c.w = make([]byte, inBufferSize), 0, 0
	}
	c.mark = c.r
}

// fill makes buf[r:w] hold at least n bytes of the reply, reading packets
// until it does.
func (c *Conn) fill(n int) error {
	for c.w-c.r < n {
		if c.eom {
			return c.fail(fmt.Errorf("mssql: the reply ended %d bytes short: %w", n-(c.w-c.r), ErrMalformed))
		}
		if err := c.readPacket(); err != nil {
			return err
		}
	}
	return nil
}

// readPacket appends the payload of the next packet to buf.
func (c *Conn) readPacket() error {
	if err := c.fillIn(headerSize); err != nil {
		return err
	}
	h := c.in[c.ir : c.ir+headerSize]
	length := int(binary.BigEndian.Uint16(h[2:]))
	if length < headerSize {
		return c.fail(ErrMalformed)
	}
	status := h[1]
	if err := c.fillIn(length); err != nil {
		return err
	}
	payload := c.in[c.ir+headerSize : c.ir+length]
	c.ir += length
	c.room(len(payload))
	c.w += copy(c.buf[c.w:], payload)
	c.eom = status&statusEOM != 0
	return nil
}

// room makes space for n more bytes behind w, keeping buf[mark:w].
func (c *Conn) room(n int) {
	if len(c.buf)-c.w >= n {
		return
	}
	kept := c.w - c.mark
	buf := c.buf
	if len(buf) < kept+n {
		buf = make([]byte, max(kept+n, 2*len(buf)))
	}
	copy(buf, c.buf[c.mark:c.w])
	c.r -= c.mark
	c.w = kept
	c.mark = 0
	c.buf = buf
}

// fillIn reads from the network until in[ir:iw] holds n bytes.
func (c *Conn) fillIn(n int) error {
	if c.iw-c.ir >= n {
		return nil
	}
	if len(c.in)-c.ir < n {
		in := c.in
		if len(in) < n {
			in = make([]byte, n)
		}
		copy(in, c.in[c.ir:c.iw])
		c.in = in
		c.iw -= c.ir
		c.ir = 0
	}
	for c.iw-c.ir < n {
		m, err := c.netConn.Read(c.in[c.iw:])
		c.iw += m
		if err != nil && c.iw-c.ir < n {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return c.fail(err)
		}
	}
	return nil
}

// next returns the next n bytes of the reply. The slice is valid until the
// next read, or, while a row is being parsed, until the row is done.
func (c *Conn) next(n int) ([]byte, error) {
	if err := c.fill(n); err != nil {
		return nil, err
	}
	b := c.buf[c.r : c.r+n : c.r+n]
	c.r += n
	return b, nil
}

func (c *Conn) u8() (byte, error) {
	b, err := c.next(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (c *Conn) u16() (uint16, error) {
	b, err := c.next(2)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(b), nil
}

func (c *Conn) u32() (uint32, error) {
	b, err := c.next(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

func (c *Conn) u64() (uint64, error) {
	b, err := c.next(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

// bVarChar reads a B_VARCHAR: a length in characters, one byte, and UTF-16.
func (c *Conn) bVarChar() (string, error) {
	n, err := c.u8()
	if err != nil {
		return "", err
	}
	b, err := c.next(2 * int(n))
	if err != nil {
		return "", err
	}
	return decodeUTF16(b), nil
}

// usVarChar reads a US_VARCHAR: a length in characters, two bytes, and UTF-16.
func (c *Conn) usVarChar() (string, error) {
	n, err := c.u16()
	if err != nil {
		return "", err
	}
	b, err := c.next(2 * int(n))
	if err != nil {
		return "", err
	}
	return decodeUTF16(b), nil
}

// skip discards n bytes of the reply.
func (c *Conn) skip(n int) error {
	for n > 0 {
		if c.r == c.w {
			if err := c.fill(1); err != nil {
				return err
			}
		}
		m := min(n, c.w-c.r)
		c.r += m
		n -= m
	}
	return nil
}

// message starts a message in the write buffer, leaving room for the first
// packet's header.
func (c *Conn) message() []byte { return append(c.wbuf[:0], make([]byte, headerSize)...) }

// send writes buf, whose first headerSize bytes are room for a header, as a
// message of type typ, split into packets of the negotiated size.
func (c *Conn) send(typ byte, buf []byte) error {
	if cap(buf) <= maxIdleBuffer {
		c.wbuf = buf[:0]
	}
	payload := len(buf) - headerSize
	max := c.packetSize - headerSize
	var reset byte
	if c.reset {
		reset, c.reset = statusResetConnection, false
	}
	if payload <= max {
		putHeader(buf, typ, statusEOM|reset, len(buf), 1)
		return c.write(buf)
	}
	out := c.out[:0]
	id := byte(1)
	for off := headerSize; off < len(buf); off += max {
		end := min(off+max, len(buf))
		status := reset
		reset = 0
		if end == len(buf) {
			status = statusEOM
		}
		var h [headerSize]byte
		putHeader(h[:], typ, status, headerSize+end-off, id)
		out = append(append(out, h[:]...), buf[off:end]...)
		id++
	}
	if cap(out) <= maxIdleBuffer {
		c.out = out[:0]
	}
	return c.write(out)
}

func putHeader(h []byte, typ, status byte, length int, id byte) {
	h[0], h[1] = typ, status
	binary.BigEndian.PutUint16(h[2:], uint16(length))
	h[4], h[5], h[6], h[7] = 0, 0, id, 0
}

func (c *Conn) write(b []byte) error {
	// A request cut off mid-write cannot be followed by an Attention: the
	// server would read the packet as the rest of the request.
	c.awaiting = false
	if _, err := c.netConn.Write(b); err != nil {
		return c.fail(err)
	}
	c.awaiting = true
	c.amu.Lock()
	c.inFlight = true
	c.amu.Unlock()
	return nil
}
