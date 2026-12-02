// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"fmt"
)

// Prelogin options.
const (
	preloginVersion    byte = 0
	preloginEncryption byte = 1
	preloginInstOpt    byte = 2
	preloginThreadID   byte = 3
	preloginMARS       byte = 4
	preloginTerminator byte = 0xff
)

// prelogin sends PRELOGIN and returns the encryption the server answers.
func (c *Conn) prelogin() (byte, error) {
	want := encryptOff
	switch c.config.Encrypt {
	case EncryptOn:
		want = encryptOn
	case EncryptOff:
		want = encryptNotSup
	}
	type option struct {
		token byte
		data  []byte
	}
	options := []option{
		{preloginVersion, []byte{1, 0, 0, 0, 0, 0}},
		{preloginEncryption, []byte{want}},
		{preloginInstOpt, []byte{0}},
		{preloginThreadID, []byte{0, 0, 0, 0}},
		{preloginMARS, []byte{0}},
	}
	b := c.message()
	offset := 5*len(options) + 1
	for _, o := range options {
		b = append(b, o.token)
		b = binary.BigEndian.AppendUint16(b, uint16(offset))
		b = binary.BigEndian.AppendUint16(b, uint16(len(o.data)))
		offset += len(o.data)
	}
	b = append(b, preloginTerminator)
	for _, o := range options {
		b = append(b, o.data...)
	}
	if err := c.send(packetPrelogin, b); err != nil {
		return 0, err
	}
	reply, err := c.readMessage(maxPreloginReply)
	if err != nil {
		return 0, err
	}
	return preloginEncryptionOf(reply)
}

// preloginEncryptionOf finds the ENCRYPTION option of a PRELOGIN reply.
func preloginEncryptionOf(reply []byte) (byte, error) {
	for i := 0; i+5 <= len(reply) && reply[i] != preloginTerminator; i += 5 {
		if reply[i] != preloginEncryption {
			continue
		}
		off := int(binary.BigEndian.Uint16(reply[i+1:]))
		n := int(binary.BigEndian.Uint16(reply[i+3:]))
		if n < 1 || off >= len(reply) {
			break
		}
		return reply[off], nil
	}
	return 0, fmt.Errorf("mssql: the PRELOGIN reply has no encryption option: %w", ErrMalformed)
}

// maxPreloginReply bounds the PRELOGIN reply, a few dozen bytes from a real
// server. It comes before TLS, from whoever answered the dial, which could
// otherwise send packets without end and have the client keep them all.
const maxPreloginReply = 64 << 10

// readMessage reads a whole reply message of at most limit bytes, for the
// short replies of the login phase.
func (c *Conn) readMessage(limit int) ([]byte, error) {
	c.startReading()
	for !c.eom {
		if c.w-c.r > limit {
			return nil, c.fail(fmt.Errorf("mssql: a reply of more than %d bytes before login: %w", limit, ErrMalformed))
		}
		if err := c.readPacket(); err != nil {
			return nil, err
		}
	}
	b := c.buf[c.r:c.w]
	c.r = c.w
	return b, nil
}
