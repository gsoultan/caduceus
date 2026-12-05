// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"errors"
)

// beginReply starts reading the reply to a request.
func (c *Conn) beginReply() {
	c.startReading()
	c.errs = c.errs[:0]
	c.ended = false
	c.affected = 0
	c.canceled = false
	c.inResult = false
	c.began = false
}

// advance reads tokens up to the next one a result is made of, a COLMETADATA,
// ROW or NBCROW, which it returns with the token's body unread, or to the end
// of the reply, when it returns tokenDone. It keeps the server's errors in
// errs, counts what statements report in affected, and applies the rest.
func (c *Conn) advance() (byte, error) {
	for !c.ended {
		c.mark = c.r
		t, err := c.u8()
		if err != nil {
			return 0, err
		}
		switch t {
		case tokenColMetadata, tokenRow, tokenNBCRow:
			return t, nil
		case tokenDone, tokenDoneProc, tokenDoneInProc:
			if err := c.doneToken(t); err != nil {
				return 0, err
			}
		case tokenReturnValue:
			if err := c.returnValue(); err != nil {
				return 0, err
			}
		case tokenError:
			e, err := c.errorToken()
			if err != nil {
				return 0, err
			}
			c.errs = append(c.errs, e)
		default:
			if err := c.otherToken(t); err != nil {
				if _, ok := err.(*Error); ok {
					continue
				}
				return 0, err
			}
		}
	}
	return tokenDone, nil
}

// doneToken reads a DONE, DONEPROC or DONEINPROC, which ends the reply when it
// is the last thing in it.
func (c *Conn) doneToken(t byte) error {
	d, err := c.done()
	if err != nil {
		return err
	}
	if d.status&doneAttn != 0 {
		// The acknowledgement of an Attention: the last thing the server
		// sends for the request, whatever was left of it.
		c.amu.Lock()
		c.attn, c.inFlight = false, false
		c.amu.Unlock()
		c.canceled = true
		c.endReply()
		return nil
	}
	// What the DONE of a SELECT counts is rows returned, not changed.
	if d.status&doneCount != 0 && t != tokenDoneProc && !c.inResult {
		c.affected += int64(d.count)
	}
	c.inResult = false
	if t != tokenDoneInProc && c.eom && c.r == c.w {
		c.amu.Lock()
		attn := c.attn
		if !attn {
			c.inFlight = false
		}
		c.amu.Unlock()
		if attn {
			// An Attention crossed the reply's end: its acknowledgement
			// follows in a message of its own, read now so that it does not
			// end the next request's reply.
			c.eom = false
			return nil
		}
		c.endReply()
	}
	return nil
}

// replyErr is how the reply ended: the server's errors, and a cancel.
func (c *Conn) replyErr() error {
	err := joinErrors(c.errs)
	if c.canceled {
		if err == nil {
			return ErrCanceled
		}
		return errors.Join(ErrCanceled, err)
	}
	return err
}

// Cancel asks the server to stop the request running on the connection, from
// any goroutine, and reports whether there was one to stop. Unlike a context
// ending, it keeps the connection: the server stops the batch where it is,
// and the reply ends with ErrCanceled once whatever it had sent is read.
// What the batch did before it stopped stays done, and a transaction open on
// the connection stays open. A request still being written is not stopped.
func (c *Conn) Cancel() bool {
	c.amu.Lock()
	defer c.amu.Unlock()
	if !c.inFlight || c.attn || c.closed.Load() {
		return c.attn
	}
	c.attn = true
	c.attention()
	return true
}

// endReply notes the end of the reply.
func (c *Conn) endReply() {
	c.ended = true
	c.mark = c.r
	if c.sentBegin != "" && !c.began && c.begin == "" {
		// The batch the BEGIN went with failed to compile, and nothing in
		// it ran: the transaction is still to begin. One that began and
		// was rolled back in the same reply is not, and must not begin
		// again under the statements after it.
		c.begin = c.sentBegin
	}
	c.sentBegin = ""
}

// returnValue reads a RETURNVALUE: an output parameter's value, of which the
// driver asks for one, a prepared statement's handle.
func (c *Conn) returnValue() error {
	b, err := c.next(2)
	if err != nil {
		return err
	}
	ordinal := binary.LittleEndian.Uint16(b)
	if _, err := c.bVarChar(); err != nil {
		return err
	}
	if _, err := c.next(1 + 4 + 2); err != nil { // status, user type, flags
		return err
	}
	var col Column
	if err := c.readTypeInfo(&col); err != nil {
		return err
	}
	c.mark = c.r
	v, err := c.readValue(&col, &c.scratch)
	if err != nil {
		return err
	}
	if ordinal == 0 && c.pending != nil && col.Type == typeIntN && v.where == inBuf && v.end-v.off == 4 {
		c.prepared(binary.LittleEndian.Uint32(c.buf[c.mark+int(v.off):]))
	}
	return nil
}
