// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"bytes"
	"encoding/binary"
)

// send writes a command, and ahead of it in the same write whatever waits to
// go out first: the COM_STMT_CLOSE of statements dropped since the last
// command, which the server does not answer, and the BEGIN of a transaction,
// whose answer is read here, before the command's.
func (c *Conn) send(buf []byte) error {
	if len(c.prefix) == 0 && c.begin == "" {
		return c.writePacket(buf)
	}
	replies := 0
	if c.isolation != "" {
		c.prefix = appendPacket(c.prefix, comQuery, c.isolation)
		replies++
	}
	if c.begin != "" {
		c.prefix = appendPacket(c.prefix, comQuery, c.begin)
		replies++
	}
	c.isolation, c.begin = "", ""
	if err := c.writeWithPrefix(buf); err != nil {
		return err
	}
	for range replies {
		if err := c.readBegin(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Conn) writeWithPrefix(buf []byte) error {
	prefix := c.prefix
	c.prefix = c.prefix[:0]
	if len(buf)-4 >= maxPacketSize {
		if err := c.write(prefix); err != nil {
			return err
		}
		return c.writePacket(buf)
	}
	c.wbuf = buf[:0]
	c.header(buf, len(buf)-4)
	if len(prefix)+len(buf) > joinedWrite {
		if err := c.write(prefix); err != nil {
			return err
		}
		return c.write(buf)
	}
	// One write for both, joined in the prefix's own buffer, which keeps its
	// room for the next. net.Buffers would make it one writev only on a bare
	// *net.TCPConn, and it allocates.
	joined := append(prefix, buf...)
	c.prefix = joined[:0]
	return c.write(joined)
}

// joinedWrite is the most a prefix and its command are joined into one write
// for. Beyond it the copy costs more than the second write saves, and the
// prefix's buffer would keep the room.
const joinedWrite = 64 << 10

// readBegin reads the answer to a BEGIN, or to the SET TRANSACTION before
// one, sent ahead of a command. A refused
// BEGIN leaves the command to run outside the transaction, so it closes the
// connection rather than let the command's result be mistaken for part of one.
func (c *Conn) readBegin() error {
	seq := c.seq
	c.seq = 1
	p, err := c.readPacket()
	c.seq = seq
	if err != nil {
		return err
	}
	switch firstByte(p) {
	case headerOK:
		if ok, valid := parseOK(p); valid {
			c.status = ok.status
		}
		return nil
	case headerErr:
		return c.fail(parseError(p))
	}
	return c.fail(ErrMalformed)
}

// appendPacket appends a whole packet of one command, sequence id 0.
func appendPacket(b []byte, cmd byte, payload string) []byte {
	n := 1 + len(payload)
	b = append(b, byte(n), byte(n>>8), byte(n>>16), 0, cmd)
	return append(b, payload...)
}

// queueClose drops a prepared statement on the server with the next command,
// once however often it is asked to.
func (c *Conn) queueClose(id uint32) {
	if n := len(c.prefix); n >= 9 && bytes.Equal(c.prefix[n-9:n-4], []byte{5, 0, 0, 0, comStmtClose}) && binary.LittleEndian.Uint32(c.prefix[n-4:]) == id {
		return
	}
	c.prefix = append(c.prefix, 5, 0, 0, 0, comStmtClose)
	c.prefix = binary.LittleEndian.AppendUint32(c.prefix, id)
}
