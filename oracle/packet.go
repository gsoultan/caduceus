// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
)

// TNS packet types.
const (
	pktConnect  = 1
	pktAccept   = 2
	pktRefuse   = 4
	pktRedirect = 5
	pktData     = 6
	pktResend   = 11
	pktMarker   = 12
)

// The TNS versions offered: 300 (Oracle 8) to 317 (Oracle 23).
const (
	tnsVersion    = 317
	tnsLoVersion  = 300
	tnsOptions    = 1 | 2048
	defaultSDU    = 0x200000
	maxPacketSize = 1 << 24
)

// errMalformed reports a packet or message that does not parse.
var errMalformed = errors.New("oracle: malformed message")

// errReset is the break the server sent mid-reply; the connection has been
// reset and the reply continues with what it has to say, usually an error.
var errReset = errors.New("oracle: connection reset by the server's break")

// transport reads and writes TNS packets, and the TTC stream inside data
// packets.
type transport struct {
	nc net.Conn
	br *bufio.Reader

	// set by ACCEPT
	version   uint16
	sdu       int
	large     bool // 4-byte packet lengths, after the handshake on 315+
	acfl0     byte
	acfl1     byte
	bigChunks bool // CLR chunks with 4-byte lengths
	chunkSize int

	in  []byte // TTC bytes received and not yet read
	pos int
	out []byte // TTC bytes of the request being built

	ttcVersion byte
	eos        bool // end-of-call status in summaries
	fsap       bool
}

func newTransport(nc net.Conn) *transport {
	return &transport{nc: nc, br: bufio.NewReaderSize(nc, 64<<10), sdu: defaultSDU, chunkSize: 0x40}
}

// readPacket reads one packet: its type, flags and the bytes after the
// 8-byte header.
func (t *transport) readPacket() (typ, flags byte, body []byte, err error) {
	var h [8]byte
	if _, err = io.ReadFull(t.br, h[:]); err != nil {
		return
	}
	var n int
	if t.large {
		n = int(binary.BigEndian.Uint32(h[:4]))
	} else {
		n = int(binary.BigEndian.Uint16(h[:2]))
	}
	if n < 8 || n > maxPacketSize {
		return 0, 0, nil, errMalformed
	}
	body = make([]byte, n-8)
	if _, err = io.ReadFull(t.br, body); err != nil {
		return
	}
	return h[4], h[5], body, nil
}

func (t *transport) writePacket(typ, flags byte, body []byte) error {
	n := len(body) + 8
	buf := make([]byte, 8, n)
	if t.large {
		binary.BigEndian.PutUint32(buf, uint32(n))
	} else {
		binary.BigEndian.PutUint16(buf, uint16(n))
	}
	buf[4], buf[5] = typ, flags
	buf = append(buf, body...)
	_, err := t.nc.Write(buf)
	return err
}

// connect sends CONNECT with the connect descriptor and reads the answer,
// returning the address a REDIRECT names, if any.
func (t *transport) connect(descriptor string) (redirect string, err error) {
	data := []byte(descriptor)
	const offset = 70
	body := make([]byte, offset-8)
	binary.BigEndian.PutUint16(body[0:], tnsVersion)
	binary.BigEndian.PutUint16(body[2:], tnsLoVersion)
	binary.BigEndian.PutUint16(body[4:], tnsOptions)
	binary.BigEndian.PutUint16(body[6:], uint16(min(t.sdu, 0xffff)))
	binary.BigEndian.PutUint16(body[8:], 0xffff)
	body[10], body[11] = 79, 152             // NT protocol characteristics
	binary.BigEndian.PutUint16(body[14:], 1) // our one, for byte order
	binary.BigEndian.PutUint16(body[16:], uint16(len(data)))
	binary.BigEndian.PutUint16(body[18:], offset)
	body[24], body[25] = 1, 1 // ACFL0, ACFL1
	binary.BigEndian.PutUint32(body[50:], uint32(t.sdu))
	binary.BigEndian.PutUint32(body[54:], 0x200000)
	if len(data) <= 230 {
		body = append(body, data...)
		if err := t.writePacket(pktConnect, 0, body); err != nil {
			return "", err
		}
	} else {
		// A long descriptor follows the CONNECT in a data packet.
		if err := t.writePacket(pktConnect, 0, body); err != nil {
			return "", err
		}
		if err := t.writePacket(pktData, 0, append([]byte{0, 0}, data...)); err != nil {
			return "", err
		}
	}
	for {
		typ, flags, b, err := t.readPacket()
		if err != nil {
			return "", err
		}
		switch typ {
		case pktResend:
			if len(data) <= 230 {
				if err := t.writePacket(pktConnect, 0, body); err != nil {
					return "", err
				}
			} else {
				if err := t.writePacket(pktConnect, 0, body); err != nil {
					return "", err
				}
				if err := t.writePacket(pktData, 0, append([]byte{0, 0}, data...)); err != nil {
					return "", err
				}
			}
			continue
		case pktAccept:
			return "", t.accept(flags, b)
		case pktRefuse:
			return "", refused(b)
		case pktRedirect:
			if len(b) < 4 {
				return "", errMalformed
			}
			n := int(binary.BigEndian.Uint16(b[0:]))
			var addr []byte
			if len(b) >= 4+n && n > 0 {
				addr = b[4 : 4+n]
			} else {
				// The address follows in a data packet.
				_, _, d, err := t.readPacket()
				if err != nil {
					return "", err
				}
				if len(d) < 2 {
					return "", errMalformed
				}
				addr = d[2:]
			}
			s := string(addr)
			if i := strings.IndexByte(s, 0); i >= 0 {
				s = s[:i]
			}
			return s, nil
		default:
			return "", fmt.Errorf("oracle: unexpected packet type %d to CONNECT", typ)
		}
	}
}

func (t *transport) accept(flags byte, b []byte) error {
	// b starts after the 8-byte header.
	if len(b) < 16 {
		return errMalformed
	}
	t.version = binary.BigEndian.Uint16(b[0:])
	if t.version < tnsLoVersion {
		return fmt.Errorf("oracle: the server speaks TNS version %d; 300 or later is needed", t.version)
	}
	t.sdu = int(binary.BigEndian.Uint16(b[4:]))
	t.acfl0, t.acfl1 = b[14], b[15]
	if t.version >= 315 && len(b) >= 32 {
		t.sdu = int(binary.BigEndian.Uint32(b[24:]))
		tdu := int(binary.BigEndian.Uint32(b[28:]))
		if tdu < t.sdu {
			t.sdu = tdu
		}
	}
	if t.sdu < 512 {
		t.sdu = 512
	}
	t.large = t.version >= 315
	return nil
}

// refused turns a REFUSE packet into an error, with the ORA- or TNS- code
// its description carries.
func refused(b []byte) error {
	msg := ""
	if len(b) >= 4 {
		n := int(binary.BigEndian.Uint16(b[2:]))
		if len(b) >= 4+n {
			msg = string(b[4 : 4+n])
		}
	}
	code := 12564 // ORA-12564: connection refused
	if i := strings.Index(msg, "(ERR="); i >= 0 {
		rest := msg[i+5:]
		if j := strings.IndexByte(rest, ')'); j >= 0 {
			if n, err := strconv.Atoi(rest[:j]); err == nil {
				code = n
			}
		}
	}
	return &Error{Code: code, Message: "connection refused: " + msg}
}

// begin starts a new request.
func (t *transport) begin() { t.out = t.out[:0] }

// send writes the request in data packets of at most the session data unit.
func (t *transport) send() error {
	t.in, t.pos = t.in[:0], 0
	max := t.sdu - 10
	data := t.out
	for {
		n := min(len(data), max)
		body := make([]byte, 2, 2+n)
		body = append(body, data[:n]...)
		if err := t.writePacket(pktData, 0, body); err != nil {
			return err
		}
		data = data[n:]
		if len(data) == 0 {
			return nil
		}
	}
}

// fill reads data packets until n bytes are buffered. A break marker resets
// the connection and returns errReset.
func (t *transport) fill(n int) error {
	for len(t.in)-t.pos < n {
		typ, _, b, err := t.readPacket()
		if err != nil {
			return err
		}
		switch typ {
		case pktData:
			if len(b) < 2 {
				return errMalformed
			}
			if binary.BigEndian.Uint16(b) == 0x40 {
				return errors.New("oracle: the server ended the session")
			}
			if t.pos > 0 && t.pos == len(t.in) {
				t.in, t.pos = t.in[:0], 0
			}
			t.in = append(t.in, b[2:]...)
		case pktMarker:
			return t.reset()
		default:
			return fmt.Errorf("oracle: unexpected packet type %d", typ)
		}
	}
	return nil
}

// reset answers a break: it sends a reset marker, reads the server's
// markers up to its first data packet, and starts the reply afresh.
func (t *transport) reset() error {
	if err := t.writePacket(pktMarker, 0, []byte{1, 0, 2}); err != nil {
		return err
	}
	for {
		typ, _, b, err := t.readPacket()
		if err != nil {
			return err
		}
		if typ == pktMarker {
			continue
		}
		if typ != pktData || len(b) < 2 {
			return errMalformed
		}
		t.in, t.pos = append(t.in[:0], b[2:]...), 0
		return errReset
	}
}

// Writing TTC.

func (t *transport) putBytes(b ...byte) { t.out = append(t.out, b...) }

// putUB writes an unsigned integer in TTC's compressed form: a length byte
// then the big-endian bytes without leading zeros.
func (t *transport) putUB(v uint64) {
	if v == 0 {
		t.out = append(t.out, 0)
		return
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	i := 0
	for b[i] == 0 {
		i++
	}
	t.out = append(t.out, byte(8-i))
	t.out = append(t.out, b[i:]...)
}

// putSB writes a signed integer compressed: the length byte's top bit
// marks a negative.
func (t *transport) putSB(v int64) {
	if v >= 0 {
		t.putUB(uint64(v))
		return
	}
	start := len(t.out)
	t.putUB(uint64(-v))
	t.out[start] |= 0x80
}

func (t *transport) putU16(v uint16) { t.out = binary.BigEndian.AppendUint16(t.out, v) }
func (t *transport) putU32(v uint32) { t.out = binary.BigEndian.AppendUint32(t.out, v) }

// putCLR writes a byte string: short ones with a length byte, long ones in
// chunks after 0xFE.
func (t *transport) putCLR(b []byte) {
	t.out = t.appendCLR(t.out, b)
}

func (t *transport) appendCLR(out, b []byte) []byte {
	switch {
	case len(b) == 0:
		return append(out, 0)
	case len(b) <= 0xfc:
		out = append(out, byte(len(b)))
		return append(out, b...)
	}
	out = append(out, 0xfe)
	size := t.chunkSize
	if t.bigChunks {
		size = 0x7fff
	}
	for len(b) > 0 {
		n := min(len(b), size)
		if t.bigChunks {
			var tmp transport
			tmp.putUB(uint64(n))
			out = append(out, tmp.out...)
		} else {
			out = append(out, byte(n))
		}
		out = append(out, b[:n]...)
		b = b[n:]
	}
	return append(out, 0)
}

// putKeyVal writes a key-value pair of the logon dictionary.
func (t *transport) putKeyVal(key, val string, flag uint32) {
	if key == "" {
		t.putBytes(0)
	} else {
		t.putUB(uint64(len(key)))
		t.putCLR([]byte(key))
	}
	if val == "" {
		t.putBytes(0)
	} else {
		t.putUB(uint64(len(val)))
		t.putCLR([]byte(val))
	}
	t.putUB(uint64(flag))
}

// Reading TTC.

func (t *transport) take(n int) ([]byte, error) {
	if n < 0 {
		return nil, errMalformed
	}
	if err := t.fill(n); err != nil {
		return nil, err
	}
	b := t.in[t.pos : t.pos+n : t.pos+n]
	t.pos += n
	return b, nil
}

func (t *transport) byte() (byte, error) {
	b, err := t.take(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

// ub reads a compressed unsigned integer.
func (t *transport) ub() (uint64, error) {
	n, err := t.byte()
	if err != nil {
		return 0, err
	}
	n &= 0x7f
	if n == 0 {
		return 0, nil
	}
	if n > 8 {
		return 0, errMalformed
	}
	b, err := t.take(int(n))
	if err != nil {
		return 0, err
	}
	var v uint64
	for _, c := range b {
		v = v<<8 | uint64(c)
	}
	return v, nil
}

// sb reads a compressed signed integer.
func (t *transport) sb() (int64, error) {
	n, err := t.byte()
	if err != nil {
		return 0, err
	}
	neg := n&0x80 != 0
	n &= 0x7f
	if n == 0 {
		return 0, nil
	}
	if n > 8 {
		return 0, errMalformed
	}
	b, err := t.take(int(n))
	if err != nil {
		return 0, err
	}
	var v int64
	for _, c := range b {
		v = v<<8 | int64(c)
	}
	if neg {
		v = -v
	}
	return v, nil
}

// int reads a compressed integer as an int.
func (t *transport) int() (int, error) {
	v, err := t.sb()
	return int(v), err
}

func (t *transport) u16() (uint16, error) {
	b, err := t.take(2)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(b), nil
}

func (t *transport) u32() (uint32, error) {
	b, err := t.take(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}

// clr reads a byte string; nil is NULL.
func (t *transport) clr() ([]byte, error) {
	n, err := t.byte()
	if err != nil {
		return nil, err
	}
	switch n {
	case 0, 0xff, 0xfd:
		return nil, nil
	case 0xfe:
		var out []byte
		for {
			var size int
			if t.bigChunks {
				v, err := t.sb()
				if err != nil {
					return nil, err
				}
				size = int(v)
			} else {
				c, err := t.byte()
				if err != nil {
					return nil, err
				}
				size = int(c)
			}
			if size <= 0 {
				if out == nil {
					out = []byte{}
				}
				return out, nil
			}
			chunk, err := t.take(size)
			if err != nil {
				return nil, err
			}
			out = append(out, chunk...)
		}
	}
	b, err := t.take(int(n))
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), b...), nil
}

// dlc reads a length then a byte string, cut to the length.
func (t *transport) dlc() ([]byte, error) {
	n, err := t.int()
	if err != nil || n <= 0 {
		return nil, err
	}
	b, err := t.clr()
	if len(b) > n {
		b = b[:n]
	}
	return b, err
}

// keyVal reads a key-value pair of a dictionary.
func (t *transport) keyVal() (key, val []byte, num int, err error) {
	if key, err = t.dlc(); err != nil {
		return
	}
	if val, err = t.dlc(); err != nil {
		return
	}
	num, err = t.int()
	return
}

// cstring reads a NUL-terminated string.
func (t *transport) cstring(max int) (string, error) {
	var out []byte
	for range max {
		c, err := t.byte()
		if err != nil {
			return "", err
		}
		if c == 0 {
			break
		}
		out = append(out, c)
	}
	return string(out), nil
}
