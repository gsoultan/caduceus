// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"encoding/binary"
	"errors"
	"math"
	"net"
)

// The native protocol, version 4.
const (
	protoVersion  = 0x04
	headerSize    = 9
	maxFrameBody  = 256 << 20
	eventStreamID = -1
)

// Opcodes.
const (
	opError         = 0x00
	opStartup       = 0x01
	opReady         = 0x02
	opAuthenticate  = 0x03
	opOptions       = 0x05
	opSupported     = 0x06
	opQuery         = 0x07
	opResult        = 0x08
	opPrepare       = 0x09
	opExecute       = 0x0a
	opRegister      = 0x0b
	opEvent         = 0x0c
	opBatch         = 0x0d
	opAuthChallenge = 0x0e
	opAuthResponse  = 0x0f
	opAuthSuccess   = 0x10
)

// Frame flags.
const (
	flagCompression   = 0x01
	flagTracing       = 0x02
	flagCustomPayload = 0x04
	flagWarning       = 0x08
)

// errMalformed reports a frame that does not parse.
var errMalformed = errors.New("cassandra: malformed frame")

// frame is a response: its header's fields and its body.
type frame struct {
	flags    byte
	stream   int16
	opcode   byte
	body     []byte
	warnings []string
	traceID  UUID
	payload  map[string][]byte
}

// appendHeader appends a request header for a body of n bytes.
func appendHeader(b []byte, flags byte, stream int16, opcode byte, n int) []byte {
	b = append(b, protoVersion, flags)
	b = binary.BigEndian.AppendUint16(b, uint16(stream))
	b = append(b, opcode)
	return binary.BigEndian.AppendUint32(b, uint32(n))
}

// writer builds a request body.
type writer struct{ b []byte }

func (w *writer) byte(v byte)     { w.b = append(w.b, v) }
func (w *writer) short(v uint16)  { w.b = binary.BigEndian.AppendUint16(w.b, v) }
func (w *writer) int(v int32)     { w.b = binary.BigEndian.AppendUint32(w.b, uint32(v)) }
func (w *writer) long(v int64)    { w.b = binary.BigEndian.AppendUint64(w.b, uint64(v)) }
func (w *writer) string(s string) { w.short(uint16(len(s))); w.b = append(w.b, s...) }
func (w *writer) longString(s string) {
	w.int(int32(len(s)))
	w.b = append(w.b, s...)
}
func (w *writer) shortBytes(v []byte) { w.short(uint16(len(v))); w.b = append(w.b, v...) }

// bytes writes [bytes]: a nil slice is null.
func (w *writer) bytes(v []byte) {
	if v == nil {
		w.int(-1)
		return
	}
	w.int(int32(len(v)))
	w.b = append(w.b, v...)
}

func (w *writer) stringMap(m map[string]string) {
	w.short(uint16(len(m)))
	for k, v := range m {
		w.string(k)
		w.string(v)
	}
}

func (w *writer) stringList(l []string) {
	w.short(uint16(len(l)))
	for _, s := range l {
		w.string(s)
	}
}

// reader parses a response body. The first error sticks, and every read after
// it returns zero values.
type reader struct {
	b   []byte
	err error
}

func (r *reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || n > len(r.b) {
		r.err = errMalformed
		return nil
	}
	v := r.b[:n:n]
	r.b = r.b[n:]
	return v
}

func (r *reader) byte() byte {
	if v := r.take(1); v != nil {
		return v[0]
	}
	return 0
}

func (r *reader) short() uint16 {
	if v := r.take(2); v != nil {
		return binary.BigEndian.Uint16(v)
	}
	return 0
}

func (r *reader) int() int32 {
	if v := r.take(4); v != nil {
		return int32(binary.BigEndian.Uint32(v))
	}
	return 0
}

func (r *reader) long() int64 {
	if v := r.take(8); v != nil {
		return int64(binary.BigEndian.Uint64(v))
	}
	return 0
}

func (r *reader) string() string     { return string(r.take(int(r.short()))) }
func (r *reader) longString() string { return string(r.take(int(r.int()))) }
func (r *reader) shortBytes() []byte { return r.take(int(r.short())) }

// bytes reads [bytes]; null is nil, and an empty value a non-nil empty slice.
func (r *reader) bytes() []byte {
	n := r.int()
	if n < 0 || r.err != nil {
		return nil
	}
	v := r.take(int(n))
	if v == nil && r.err == nil {
		return []byte{}
	}
	return v
}

func (r *reader) uuid() UUID {
	var u UUID
	copy(u[:], r.take(16))
	return u
}

func (r *reader) stringList() []string {
	n := int(r.short())
	if n > len(r.b)/2 {
		r.err = errMalformed
		return nil
	}
	l := make([]string, 0, n)
	for range n {
		l = append(l, r.string())
	}
	return l
}

func (r *reader) stringMultimap() map[string][]string {
	n := int(r.short())
	if n > len(r.b)/2 {
		r.err = errMalformed
		return nil
	}
	m := make(map[string][]string, n)
	for range n {
		k := r.string()
		m[k] = r.stringList()
	}
	return m
}

func (r *reader) bytesMap() map[string][]byte {
	n := int(r.short())
	if n > len(r.b)/2 {
		r.err = errMalformed
		return nil
	}
	m := make(map[string][]byte, n)
	for range n {
		k := r.string()
		m[k] = r.bytes()
	}
	return m
}

// inet reads [inet]: an address and a port.
func (r *reader) inet() (net.IP, int32) {
	n := int(r.byte())
	if n != 4 && n != 16 {
		r.err = errMalformed
		return nil, 0
	}
	ip := net.IP(append([]byte(nil), r.take(n)...))
	return ip, r.int()
}

// parseFrame splits a response's body into what its flags announce and the
// rest, decompressing it first if it comes compressed.
func parseFrame(header [headerSize]byte, body []byte) (frame, error) {
	f := frame{flags: header[1], stream: int16(binary.BigEndian.Uint16(header[2:])), opcode: header[4]}
	if header[0] != protoVersion|0x80 {
		return f, errMalformed
	}
	if f.flags&flagCompression != 0 {
		var err error
		if body, err = decompressBody(body); err != nil {
			return f, err
		}
	}
	r := reader{b: body}
	if f.flags&flagTracing != 0 {
		f.traceID = r.uuid()
	}
	if f.flags&flagWarning != 0 {
		f.warnings = r.stringList()
	}
	if f.flags&flagCustomPayload != 0 {
		f.payload = r.bytesMap()
	}
	if r.err != nil {
		return f, r.err
	}
	f.body = r.b
	return f, nil
}

// Consistency is a consistency level.
type Consistency uint16

// The consistency levels.
const (
	Any         Consistency = 0x0000
	One         Consistency = 0x0001
	Two         Consistency = 0x0002
	Three       Consistency = 0x0003
	Quorum      Consistency = 0x0004
	All         Consistency = 0x0005
	LocalQuorum Consistency = 0x0006
	EachQuorum  Consistency = 0x0007
	Serial      Consistency = 0x0008
	LocalSerial Consistency = 0x0009
	LocalOne    Consistency = 0x000a
)

var consistencyNames = [...]string{"ANY", "ONE", "TWO", "THREE", "QUORUM", "ALL", "LOCAL_QUORUM", "EACH_QUORUM", "SERIAL", "LOCAL_SERIAL", "LOCAL_ONE"}

func (c Consistency) String() string {
	if int(c) < len(consistencyNames) {
		return consistencyNames[c]
	}
	return "UNKNOWN"
}

// ParseConsistency parses a consistency level's name, in any case.
func ParseConsistency(s string) (Consistency, error) {
	for i, name := range consistencyNames {
		if equalFold(s, name) {
			return Consistency(i), nil
		}
	}
	return 0, errors.New("cassandra: unknown consistency " + s)
}

func equalFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		x, y := a[i], b[i]
		if 'a' <= x && x <= 'z' {
			x -= 'a' - 'A'
		}
		if 'a' <= y && y <= 'z' {
			y -= 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}

// clampInt32 is n as an int32, saturated.
func clampInt32(n int) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(n)
}
