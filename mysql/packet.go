// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"fmt"
	"io"
)

const readBufferSize = 32 << 10

// maxIdleReadBuffer is the largest read buffer kept between commands.
const maxIdleReadBuffer = 1 << 20

// readPacket returns the next packet's payload. It is a slice of the read
// buffer, valid until the next read; a payload longer than one packet is
// joined into a slice of its own.
func (c *Conn) readPacket() ([]byte, error) {
	n, err := c.readHeader()
	if err != nil {
		return nil, err
	}
	if n < maxPacketSize {
		return c.readPayload(n)
	}
	return c.readLongPacket(n)
}

func (c *Conn) readHeader() (int, error) {
	if err := c.fill(4); err != nil {
		return 0, err
	}
	h := c.rbuf[c.r : c.r+4]
	n := int(uint32(h[0]) | uint32(h[1])<<8 | uint32(h[2])<<16)
	if h[3] != c.seq {
		return 0, c.fail(fmt.Errorf("mysql: packet out of order: got sequence %d, want %d", h[3], c.seq))
	}
	c.seq++
	c.r += 4
	return n, nil
}

func (c *Conn) readPayload(n int) ([]byte, error) {
	if err := c.fill(n); err != nil {
		return nil, err
	}
	p := c.rbuf[c.r : c.r+n : c.r+n]
	c.r += n
	return p, nil
}

func (c *Conn) readLongPacket(n int) ([]byte, error) {
	var joined []byte
	for {
		if len(joined)+n > c.maxPacket {
			return nil, c.fail(fmt.Errorf("mysql: packet over the limit of %d bytes", c.maxPacket))
		}
		part, err := c.readPayload(n)
		if err != nil {
			return nil, err
		}
		joined = append(joined, part...)
		if n < maxPacketSize {
			return joined, nil
		}
		if n, err = c.readHeader(); err != nil {
			return nil, err
		}
	}
}

// fill reads until rbuf[r:w] holds at least n bytes, moving what is unread to
// the front, or growing the buffer, when there is not room behind it.
func (c *Conn) fill(n int) error {
	if c.w-c.r >= n {
		return nil
	}
	if len(c.rbuf)-c.r < n {
		c.makeRoom(n)
	}
	for c.w-c.r < n {
		m, err := c.netConn.Read(c.rbuf[c.w:])
		c.w += m
		if err != nil && c.w-c.r < n {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return c.fail(err)
		}
	}
	return nil
}

func (c *Conn) makeRoom(n int) {
	unread := c.w - c.r
	buf := c.rbuf
	if len(buf) < n {
		buf = make([]byte, max(n, 2*len(buf)))
	}
	copy(buf, c.rbuf[c.r:c.w])
	c.rbuf, c.r, c.w = buf, 0, unread
}

// command starts a command in the write buffer: the packet header, left to
// writePacket to fill, and the command byte.
func (c *Conn) command(cmd byte) []byte {
	c.seq = 0
	if len(c.rbuf) > maxIdleReadBuffer && c.r == c.w {
		// A large value grew the buffer; let it go rather than keep it for
		// the life of the connection, times every connection of a pool.
		c.rbuf, c.r, c.w = make([]byte, readBufferSize), 0, 0
	}
	return append(c.wbuf[:0], 0, 0, 0, 0, cmd)
}

// writePacket sends buf, whose first four bytes are room for the header, as
// one packet or, if it is too long for one, as several. It keeps buf as the
// write buffer for the next command.
func (c *Conn) writePacket(buf []byte) error {
	if cap(buf) <= 1<<20 {
		c.wbuf = buf[:0]
	}
	payload := len(buf) - 4
	if payload < maxPacketSize {
		c.header(buf, payload)
		return c.write(buf)
	}
	return c.writeLongPacket(buf[4:])
}

func (c *Conn) writeLongPacket(payload []byte) error {
	var head [4]byte
	for {
		n := min(len(payload), maxPacketSize)
		c.header(head[:], n)
		if err := c.write(head[:]); err != nil {
			return err
		}
		if err := c.write(payload[:n]); err != nil {
			return err
		}
		payload = payload[n:]
		if n < maxPacketSize {
			return nil
		}
	}
}

func (c *Conn) header(buf []byte, n int) {
	buf[0], buf[1], buf[2], buf[3] = byte(n), byte(n>>8), byte(n>>16), c.seq
	c.seq++
}

func (c *Conn) write(b []byte) error {
	if _, err := c.netConn.Write(b); err != nil {
		return c.fail(err)
	}
	return nil
}
