// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/gsoultan/caduceus/internal/cityhash"
	"github.com/gsoultan/caduceus/internal/lz4"
)

// A compressed block travels as frames: a CityHash128 of the rest, then the
// method, the frame's size with its 9-byte header, the size uncompressed,
// and the data.
const (
	frameChecksum = 16
	frameHeader   = 9
	methodNone    = 0x02
	methodLZ4     = 0x82
	// maxFrame is how much of a block one frame the driver sends holds, as
	// the server's own frames hold.
	maxFrame = 1 << 20
)

// settingCompression names the method the server compresses with.
const settingCompression = "network_compression_method"

// compressed reports whether a packet's block comes compressed when the
// connection asked for compression: the blocks of data are, the logs and
// profile events the server sends beside them are not.
func compressed(packet uint64) bool {
	return packet == serverData || packet == serverTotals || packet == serverExtremes
}

// readCompressed reads a block that comes as compressed frames. What has
// been read off the socket past the packet's header is frames: it is moved
// aside, and the frames are decompressed into the buffer as the block
// decoder asks for bytes, then what is left of them is put back.
func (c *Conn) readCompressed(b *block) error {
	c.raw = append(c.raw[:0], c.buf[c.r:c.w]...)
	c.rawR = 0
	c.w = c.r
	c.frames = true
	err := c.readBlock(b)
	c.frames = false
	if err != nil {
		return err
	}
	if c.r != c.w {
		return c.fail(fmt.Errorf("clickhouse: a compressed block ends inside a frame: %w", ErrMalformed))
	}
	rest := c.raw[c.rawR:]
	c.room(len(rest))
	c.w += copy(c.buf[c.w:], rest)
	c.raw, c.rawR = c.raw[:0], 0
	if cap(c.raw) > maxIdleBuffer {
		c.raw = nil
	}
	return nil
}

// room makes room in buf for n more bytes after w, keeping what is unread
// and the block that is pinned.
func (c *Conn) room(n int) {
	if len(c.buf)-c.w >= n {
		return
	}
	keep := c.r
	if c.pin >= 0 {
		keep = c.pin
	}
	c.makeRoom(keep, c.w-c.r+n)
}

// moreFrames decompresses frames into buf until it holds n unread bytes.
func (c *Conn) moreFrames(n int) error {
	keep := c.r
	if c.pin >= 0 {
		keep = c.pin
	}
	for c.w-c.r < n {
		if c.w-keep > c.maxBlock {
			return c.fail(fmt.Errorf("clickhouse: a block is larger than MaxBlockSize, %d bytes", c.maxBlock))
		}
		if err := c.fillRaw(frameChecksum + frameHeader); err != nil {
			return err
		}
		h := c.raw[c.rawR:]
		method := h[frameChecksum]
		size := int(binary.LittleEndian.Uint32(h[frameChecksum+1:]))
		plain := int(binary.LittleEndian.Uint32(h[frameChecksum+5:]))
		if size < frameHeader || size > c.maxBlock+frameHeader || plain > c.maxBlock {
			return c.fail(fmt.Errorf("clickhouse: a compressed frame of %d bytes, %d uncompressed: %w", size, plain, ErrMalformed))
		}
		if err := c.fillRaw(frameChecksum + size); err != nil {
			return err
		}
		frame := c.raw[c.rawR : c.rawR+frameChecksum+size]
		sum := cityhash.Hash128(frame[frameChecksum:])
		if sum.Low != binary.LittleEndian.Uint64(frame) || sum.High != binary.LittleEndian.Uint64(frame[8:]) {
			return c.fail(fmt.Errorf("clickhouse: a compressed frame's checksum does not match: %w", ErrMalformed))
		}
		data := frame[frameChecksum+frameHeader:]
		c.room(plain)
		if keep = c.r; c.pin >= 0 {
			keep = c.pin
		}
		dst := c.buf[c.w : c.w+plain]
		switch method {
		case methodLZ4:
			if err := lz4.Decode(dst, data); err != nil {
				return c.fail(fmt.Errorf("clickhouse: %w: %w", err, ErrMalformed))
			}
		case methodNone:
			if len(data) != plain {
				return c.fail(fmt.Errorf("clickhouse: an uncompressed frame of the wrong size: %w", ErrMalformed))
			}
			copy(dst, data)
		default:
			return c.fail(fmt.Errorf("clickhouse: compression method 0x%02x; the driver reads LZ4: %w", method, ErrMalformed))
		}
		c.w += plain
		c.rawR += frameChecksum + size
	}
	return nil
}

// fillRaw reads off the socket until raw holds n unread bytes.
func (c *Conn) fillRaw(n int) error {
	if len(c.raw)-c.rawR >= n {
		return nil
	}
	if c.rawR > 0 {
		c.raw = c.raw[:copy(c.raw, c.raw[c.rawR:])]
		c.rawR = 0
	}
	for len(c.raw) < n {
		if cap(c.raw)-len(c.raw) < minRead {
			grown := make([]byte, len(c.raw), max(2*cap(c.raw), n+minRead))
			copy(grown, c.raw)
			c.raw = grown
		}
		m, err := c.netConn.Read(c.raw[len(c.raw):cap(c.raw)])
		c.raw = c.raw[:len(c.raw)+m]
		if err != nil && len(c.raw) < n {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return c.fail(err)
		}
	}
	return nil
}

// compressFrom compresses w[from:], the body of a Data packet, into frames
// in its place.
func (c *Conn) compressFrom(w []byte, from int) []byte {
	c.zbuf = append(c.zbuf[:0], w[from:]...)
	w = w[:from]
	body := c.zbuf
	for len(body) > 0 {
		chunk := body[:min(len(body), maxFrame)]
		body = body[len(chunk):]
		start := len(w)
		w = append(w, make([]byte, frameChecksum+frameHeader)...)
		w = lz4.Encode(w, chunk)
		size := len(w) - start - frameChecksum
		h := w[start:]
		h[frameChecksum] = methodLZ4
		binary.LittleEndian.PutUint32(h[frameChecksum+1:], uint32(size))
		binary.LittleEndian.PutUint32(h[frameChecksum+5:], uint32(len(chunk)))
		sum := cityhash.Hash128(h[frameChecksum : frameChecksum+size])
		binary.LittleEndian.PutUint64(h, sum.Low)
		binary.LittleEndian.PutUint64(h[8:], sum.High)
	}
	if cap(c.zbuf) > maxIdleBuffer {
		c.zbuf = nil
	}
	return w
}

// appendEmptyBlock appends a Data packet of no columns and no rows, which
// ends the external tables after a query and the data of an INSERT.
func (c *Conn) appendEmptyBlock(b []byte) []byte {
	b = appendUvarint(b, clientData)
	b = appendString(b, "")
	from := len(b)
	b = appendBlockInfo(b)
	b = appendUvarint(b, 0)
	b = appendUvarint(b, 0)
	if c.compress {
		b = c.compressFrom(b, from)
	}
	return b
}
