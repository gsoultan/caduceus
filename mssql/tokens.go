// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"fmt"
	"strconv"
)

// doneToken is a DONE, DONEPROC or DONEINPROC.
type doneToken struct {
	status uint16
	count  uint64
}

func (c *Conn) done() (doneToken, error) {
	b, err := c.next(12)
	if err != nil {
		return doneToken{}, err
	}
	return doneToken{status: binary.LittleEndian.Uint16(b), count: binary.LittleEndian.Uint64(b[4:])}, nil
}

// otherToken reads a token that is neither a result's nor the end of one:
// ERROR, which it returns as a *Error, and INFO, ENVCHANGE and the rest,
// which it applies or skips.
func (c *Conn) otherToken(token byte) error {
	switch token {
	case tokenError:
		e, err := c.errorToken()
		if err != nil {
			return err
		}
		return e
	case tokenInfo:
		e, err := c.errorToken()
		if err == nil && c.ready && c.config.OnNotice != nil {
			c.config.OnNotice(e)
		}
		return err
	case tokenEnvChange:
		return c.envChange()
	case tokenReturnStatus:
		_, err := c.next(4)
		return err
	case tokenOrder, tokenFeatureExtAck, tokenSSPI, tokenFedAuthInfo, tokenTabName, tokenColInfo:
		return c.skipToken(token)
	}
	return c.fail(fmt.Errorf("mssql: unexpected token 0x%02x: %w", token, ErrMalformed))
}

func (c *Conn) skipToken(token byte) error {
	if token == tokenFeatureExtAck {
		for {
			id, err := c.u8()
			if err != nil || id == 0xff {
				return err
			}
			n, err := c.u32()
			if err != nil {
				return err
			}
			if err := c.skip(int(n)); err != nil {
				return err
			}
		}
	}
	var n int
	if token == tokenSSPI || token == tokenOrder || token == tokenTabName || token == tokenColInfo {
		v, err := c.u16()
		n = int(v)
		if err != nil {
			return err
		}
	} else {
		v, err := c.u32()
		n = int(v)
		if err != nil {
			return err
		}
	}
	return c.skip(n)
}

// errorToken reads an ERROR or INFO token.
func (c *Conn) errorToken() (*Error, error) {
	if _, err := c.u16(); err != nil { // length
		return nil, err
	}
	b, err := c.next(6)
	if err != nil {
		return nil, err
	}
	e := &Error{Number: int32(binary.LittleEndian.Uint32(b)), State: b[4], Class: b[5]}
	if e.Message, err = c.usVarChar(); err != nil {
		return nil, err
	}
	if e.ServerName, err = c.bVarChar(); err != nil {
		return nil, err
	}
	if e.ProcName, err = c.bVarChar(); err != nil {
		return nil, err
	}
	line, err := c.u32()
	e.LineNo = int32(line)
	return e, err
}

// envChange applies an ENVCHANGE: the database, the packet size and the
// transaction descriptor are what the connection keeps.
func (c *Conn) envChange() error {
	n, err := c.u16()
	if err != nil {
		return err
	}
	b, err := c.next(int(n))
	if err != nil {
		return err
	}
	if len(b) < 1 {
		return c.fail(ErrMalformed)
	}
	switch b[0] {
	case envDatabase:
		if s, ok := bVarCharOf(b[1:]); ok {
			c.database = s
		}
	case envPacketSize:
		if s, ok := bVarCharOf(b[1:]); ok {
			if size, err := strconv.Atoi(s); err == nil && size >= 512 && size <= 32767 {
				c.packetSize = size
			}
		}
	case envBeginTran:
		if len(b) >= 10 && b[1] == 8 {
			copy(c.tx[:], b[2:10])
			c.began = true
		}
	case envCommitTran:
		c.tx = [8]byte{}
	case envRollbackTran, envDefectTran:
		c.tx = [8]byte{}
		// Rolled back under an open Tx, not by it: what runs next would
		// run outside the transaction, and Commit would keep only that.
		c.aborted = c.txOpen
	}
	return nil
}

// bVarCharOf reads a B_VARCHAR from the front of b.
func bVarCharOf(b []byte) (string, bool) {
	if len(b) < 1 || len(b) < 1+2*int(b[0]) {
		return "", false
	}
	return decodeUTF16(b[1 : 1+2*int(b[0])]), true
}
