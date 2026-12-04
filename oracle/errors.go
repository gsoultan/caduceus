// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"errors"
	"fmt"
	"strings"
)

// Error is an error the server reported: an ORA- code and its message.
type Error struct {
	Code     int
	Message  string
	Position int // the offset in the statement where parsing failed, if any
}

func (e *Error) Error() string {
	msg := strings.TrimSpace(e.Message)
	if strings.HasPrefix(msg, "ORA-") {
		return "oracle: " + msg
	}
	return fmt.Sprintf("oracle: ORA-%05d: %s", e.Code, msg)
}

// Common error codes.
const (
	CodeNoData            = 1403  // no data found; the end of a fetch
	CodeUniqueViolation   = 1     // unique constraint violated
	CodeTableNotFound     = 942   // table or view does not exist
	CodeInvalidLogon      = 1017  // invalid username/password
	CodeDeadlock          = 60    // deadlock detected
	CodeResourceBusy      = 54    // resource busy and NOWAIT specified
	CodeSnapshotTooOld    = 1555  // snapshot too old
	CodeCannotSerialize   = 8177  // can't serialize access for this transaction
	CodeUserCancel        = 1013  // user requested cancel of current operation
	CodeSessionKilled     = 28    // your session has been killed
	CodeNotConnected      = 3114  // not connected to ORACLE
	CodeEndOfFileChannel  = 3113  // end-of-file on communication channel
	CodeNoListener        = 12541 // TNS: no listener
	CodeUnknownService    = 12514 // listener does not know of the service
	CodeLogMinerNoLogfile = 1291  // missing log file
)

// IsCode reports whether err is a server error with one of the codes.
func IsCode(err error, codes ...int) bool {
	var e *Error
	if !errors.As(err, &e) {
		return false
	}
	for _, c := range codes {
		if e.Code == c {
			return true
		}
	}
	return false
}

// summary is the status at the end of a call.
type summary struct {
	code     int
	rows     int64 // rows processed: affected by DML, or fetched so far
	cursor   int
	position int
	message  string
}

// readSummary reads message 4, the call's status.
func (c *Conn) readSummary() (*summary, error) {
	t := c.t
	s := &summary{}
	var err error
	skip := func(f func() (int64, error)) {
		if err == nil {
			_, err = f()
		}
	}
	read := func(f func() (int64, error)) int64 {
		if err != nil {
			return 0
		}
		var v int64
		v, err = f()
		return v
	}
	raw := func() (int64, error) { b, e := t.byte(); return int64(b), e }
	if t.eos {
		skip(t.sb)
	}
	if t.ttcVersion >= 3 && t.fsap {
		skip(t.sb)
	}
	s.rows = read(t.sb)
	s.code = int(read(t.sb))
	skip(t.sb) // array element with an error
	skip(t.sb) // its error
	s.cursor = int(read(t.sb))
	s.position = int(read(t.sb))
	skip(raw) // SQL type
	skip(raw) // fatal
	if t.ttcVersion >= 4 {
		skip(t.sb) // flags
		skip(t.sb) // user cursor options
	} else {
		skip(raw)
		skip(raw)
	}
	skip(raw)  // UPI parameter
	skip(raw)  // warning flags
	skip(t.sb) // rowid: relative block address,
	skip(t.sb) // partition,
	skip(raw)  // table,
	skip(t.sb) // block,
	skip(t.sb) // slot
	skip(t.sb) // OS error
	skip(raw)  // statement number
	skip(raw)  // call number
	skip(t.sb) // padding
	skip(t.sb) // successful iterations
	if err != nil {
		return nil, err
	}
	if _, err := t.dlc(); err != nil { // the logical rowid
		return nil, err
	}
	var batch []*Error
	if t.ttcVersion < 7 {
		for range 3 {
			if _, err := t.dlc(); err != nil {
				return nil, err
			}
		}
	} else {
		// Batch errors: codes, row offsets, messages.
		chunked := func(n int, each func(i int) error) error {
			mark, err := t.byte()
			if err != nil {
				return err
			}
			for i := range n {
				if mark == 0xfe {
					if t.bigChunks {
						_, err = t.sb()
					} else {
						_, err = t.byte()
					}
					if err != nil {
						return err
					}
				}
				if err := each(i); err != nil {
					return err
				}
			}
			if mark == 0xfe {
				_, err = t.byte()
			}
			return err
		}
		grow := func(n int) {
			if n > 1<<16 {
				n = 1 << 16 // more is malformed; reading it fails
			}
			for len(batch) < n {
				batch = append(batch, &Error{})
			}
		}
		n, err := t.int()
		if err != nil {
			return nil, err
		}
		if n > 0 {
			grow(n)
			if err := chunked(min(n, len(batch)), func(i int) error {
				v, err := t.int()
				batch[i].Code = v
				return err
			}); err != nil {
				return nil, err
			}
		}
		if n, err = t.int(); err != nil {
			return nil, err
		}
		if n > 0 {
			grow(n)
			if err := chunked(min(n, len(batch)), func(i int) error {
				v, err := t.int()
				batch[i].Position = v
				return err
			}); err != nil {
				return nil, err
			}
		}
		if n, err = t.int(); err != nil {
			return nil, err
		}
		if n > 0 {
			grow(n)
			if _, err := t.byte(); err != nil {
				return nil, err
			}
			for i := range min(n, len(batch)) {
				if _, err := t.sb(); err != nil {
					return nil, err
				}
				m, err := t.clr()
				if err != nil {
					return nil, err
				}
				batch[i].Message = string(m)
				if _, err := t.take(2); err != nil {
					return nil, err
				}
			}
		}
		code, err := t.sb()
		if err != nil {
			return nil, err
		}
		s.code = int(code)
		if s.rows, err = t.sb(); err != nil {
			return nil, err
		}
	}
	if s.code != 0 {
		m, err := t.clr()
		if err != nil {
			return nil, err
		}
		s.message = string(m)
	}
	if len(batch) > 0 && s.code == 24381 {
		s.code, s.message = batch[0].Code, batch[0].Message
	}
	return s, nil
}

// err returns the summary's error, if it reports one. "No data" is the
// normal end of a fetch, not an error.
func (s *summary) err() error {
	if s == nil || s.code == 0 || s.code == CodeNoData {
		return nil
	}
	return &Error{Code: s.code, Message: s.message, Position: s.position}
}

// readReply reads the messages of a reply up to its end. handle is offered
// each message first and reports whether it read it; the rest are read
// here. The summary of the call is kept in c.last.
func (c *Conn) readReply(handle func(msg byte) (bool, error)) error {
	t := c.t
	c.last = nil
	var callErr error
	for {
		msg, err := t.byte()
		if errors.Is(err, errReset) {
			continue
		}
		if err != nil {
			return c.broken(err)
		}
		if handle != nil {
			done, err := handle(msg)
			if errors.Is(err, errReset) {
				continue
			}
			if err != nil {
				var e *Error
				if errors.As(err, &e) {
					// A server error raised by a handler ends the call but
					// the rest of the reply must still be read.
					callErr = err
					continue
				}
				return c.broken(err)
			}
			if done {
				continue
			}
		}
		switch msg {
		case 4:
			s, err := c.readSummary()
			if errors.Is(err, errReset) {
				continue
			}
			if err != nil {
				return c.broken(err)
			}
			c.last = s
			if err := s.err(); err != nil {
				return err
			}
			return callErr
		case 9:
			if t.eos {
				if _, err := t.sb(); err != nil {
					return c.broken(err)
				}
			}
			if t.fsap {
				if _, err := t.sb(); err != nil {
					return c.broken(err)
				}
			}
			return callErr
		case 15:
			// A warning: code, length, flags, then the message.
			code, err := t.int()
			if err != nil {
				return c.broken(err)
			}
			n, err := t.int()
			if err != nil {
				return c.broken(err)
			}
			if _, err := t.sb(); err != nil {
				return c.broken(err)
			}
			if code != 0 && n > 0 {
				if _, err := t.clr(); err != nil {
					return c.broken(err)
				}
			}
		case 23:
			if err := c.serverInfo(); err != nil {
				return c.broken(err)
			}
		default:
			return c.broken(fmt.Errorf("oracle: unexpected message %d in the reply", msg))
		}
	}
}

// serverInfo reads message 23, what the server piggybacks on a reply.
func (c *Conn) serverInfo() error {
	t := c.t
	op, err := t.byte()
	if err != nil {
		return err
	}
	switch op {
	case 0:
		_, err = t.byte()
		return err
	case 2: // the server's process id
		n, err := t.int()
		if err != nil {
			return err
		}
		if _, err := t.byte(); err != nil {
			return err
		}
		_, err = t.take(n)
		return err
	case 4: // session values
		if _, err := t.sb(); err != nil {
			return err
		}
		if _, err := t.byte(); err != nil {
			return err
		}
		n, err := t.int()
		if err != nil {
			return err
		}
		for range n {
			if _, _, _, err := t.keyVal(); err != nil {
				return err
			}
		}
		flag, err := t.sb()
		if err != nil {
			return err
		}
		sid, err := t.sb()
		if err != nil {
			return err
		}
		serial, err := t.sb()
		if err != nil {
			return err
		}
		if flag&4 != 0 {
			c.sid, c.serial = int(sid), int(serial)
		}
	case 5: // NLS values
		if _, err := t.sb(); err != nil {
			return err
		}
		if _, err := t.byte(); err != nil {
			return err
		}
		n, err := t.int()
		if err != nil {
			return err
		}
		if _, err := t.byte(); err != nil {
			return err
		}
		for range n {
			if _, _, _, err := t.keyVal(); err != nil {
				return err
			}
		}
		_, err = t.sb()
		return err
	case 7: // the transaction id
		n, err := t.int()
		if err != nil {
			return err
		}
		b, err := t.clr()
		if err != nil {
			return err
		}
		if n >= 0 && len(b) > n {
			b = b[:n]
		}
		c.txID = b
	case 8:
		for _, f := range []func() (int64, error){t.sb, func() (int64, error) { b, e := t.byte(); return int64(b), e }, t.sb, t.sb, func() (int64, error) { b, e := t.byte(); return int64(b), e }} {
			if _, err := f(); err != nil {
				return err
			}
		}
		_, err = t.dlc()
		return err
	case 9:
		if _, err := t.sb(); err != nil {
			return err
		}
		_, err = t.byte()
		return err
	default:
		return fmt.Errorf("oracle: unknown server information %d", op)
	}
	return nil
}
