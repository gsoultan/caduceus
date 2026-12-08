// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"bufio"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"slices"
	"strconv"
	"time"
	"unsafe"
)

// Limits on what a reply may hold, so that a hostile or broken server
// cannot make the client allocate without bound or recurse without end.
const (
	// MaxBulkLen is Redis's own default proto-max-bulk-len.
	MaxBulkLen = 512 << 20
	// maxElements bounds the elements of one aggregate.
	maxElements = 1 << 24
	// maxDepth bounds how deeply aggregates nest.
	maxDepth = 64
	// maxLine bounds a simple string, error or number line.
	maxLine = 64 << 10
)

// ErrProtocol is a reply that does not follow RESP.
var ErrProtocol = errors.New("redis: protocol error")

// Error is an error reply: its kind, such as ERR, WRONGTYPE or NOAUTH, and
// its message.
type Error struct {
	Kind    string
	Message string
}

func (e *Error) Error() string { return "redis: " + e.Kind + " " + e.Message }

func parseError(s string) *Error {
	kind, msg, ok := splitSpace(s)
	if !ok {
		return &Error{Kind: s}
	}
	return &Error{Kind: kind, Message: msg}
}

func splitSpace(s string) (string, string, bool) {
	for i := range len(s) {
		if s[i] == ' ' {
			return s[:i], s[i+1:], true
		}
	}
	return s, "", false
}

// Map is a RESP3 map. Its keys are written as strings, whatever their
// type.
type Map map[string]any

// Push is a RESP3 push message, such as a client tracking invalidation.
type Push []any

// Verbatim is a RESP3 verbatim string with its format, such as txt.
type Verbatim struct {
	Format string
	Text   string
}

// bigArg is the length from which a string argument is sent from where it
// lies rather than copied into the command buffer: copying a large value,
// into memory that may first have to be grown, costs more than the system
// calls that writing it apart takes.
const bigArg = 64 << 10

// bigHead is how much of a large string is copied after all, to go out
// with the commands before it: a header sent alone costs a packet, and the
// server a read, of its own, which shows on every large write. Redis reads
// a query 16 KiB at a time.
const bigHead = 16 << 10

// cmdBuf is encoded commands: their bytes in b, save for large string
// arguments, which past their first bigHead bytes are sent from where they
// lie, each at its offset in b; see arg. Only strings are left in place: a
// []byte could be changed by its caller while a shared connection still
// writes it.
type cmdBuf struct {
	b   []byte
	big []bigRef
}

// bigRef is a string sent between b[:at] and b[at:].
type bigRef struct {
	at int
	s  string
}

// bulkString writes s as a bulk string, copied.
func (w *cmdBuf) bulkString(s string) {
	w.b = appendBulkString(w.b, s)
}

// arg writes one argument, as appendArg does, leaving a large string where
// it lies. Only an argument given as an interface value is left so: one of
// a string parameter would escape for being held, and with it every key a
// caller builds, which Go could have kept on the stack. An interface
// value's contents escape anyway.
func (w *cmdBuf) arg(arg any) error {
	if s, ok := arg.(string); ok {
		w.value(s)
		return nil
	}
	var err error
	w.b, err = appendArg(w.b, arg)
	return err
}

// value writes s as a bulk string, left where it lies if it is large: s
// escapes, so it is for values, not for keys a caller may build on the
// stack.
func (w *cmdBuf) value(s string) {
	if len(s) < bigArg {
		w.b = appendBulkString(w.b, s)
		return
	}
	w.b = appendHeader(w.b, '$', len(s))
	w.b = append(w.b, s[:bigHead]...)
	w.big = append(w.big, bigRef{at: len(w.b), s: s[bigHead:]})
	w.b = append(w.b, '\r', '\n')
}

// command writes a command as an array of bulk strings.
func (w *cmdBuf) command(args []any) error {
	w.b = appendHeader(w.b, '*', len(args))
	for i, arg := range args {
		if err := w.arg(arg); err != nil {
			return fmt.Errorf("redis: argument %d: %w", i, err)
		}
	}
	return nil
}

// commands writes commands one after another.
func (w *cmdBuf) commands(cmds [][]any) error {
	for _, cmd := range cmds {
		if len(cmd) == 0 {
			return errors.New("redis: an empty command")
		}
		if err := w.command(cmd); err != nil {
			return err
		}
	}
	return nil
}

// strings writes a command whose arguments are all strings, with no
// interface values to box.
func (w *cmdBuf) strings(args ...string) {
	w.b = appendHeader(w.b, '*', len(args))
	for _, a := range args {
		w.bulkString(a)
	}
}

// add appends what o holds.
func (w *cmdBuf) add(o *cmdBuf) {
	base := len(w.b)
	w.b = append(w.b, o.b...)
	for _, r := range o.big {
		w.big = append(w.big, bigRef{at: base + r.at, s: r.s})
	}
}

// truncate drops what was written from n on.
func (w *cmdBuf) truncate(n int) {
	w.b = w.b[:n]
	for len(w.big) > 0 && w.big[len(w.big)-1].at >= n {
		w.big[len(w.big)-1] = bigRef{}
		w.big = w.big[:len(w.big)-1]
	}
}

// cut takes out what was written from start up to end, moving up what
// follows.
func (w *cmdBuf) cut(start, end int) {
	w.b = append(w.b[:start], w.b[end:]...)
	kept := w.big[:0]
	for _, r := range w.big {
		switch {
		case r.at < start:
			kept = append(kept, r)
		case r.at >= end:
			kept = append(kept, bigRef{at: r.at - (end - start), s: r.s})
		}
	}
	clear(w.big[len(kept):])
	w.big = kept
}

// reset empties w, giving up a buffer grown past 1 MiB, and the strings it
// held on to.
func (w *cmdBuf) reset() {
	w.b = w.b[:0]
	if cap(w.b) > 1<<20 {
		w.b = nil
	}
	clear(w.big)
	w.big = w.big[:0]
}

// writeTo writes the commands to conn: in one write, or, around each large
// string, in pieces.
func (w *cmdBuf) writeTo(conn net.Conn) error {
	if len(w.big) == 0 {
		_, err := conn.Write(w.b)
		return err
	}
	off := 0
	for _, r := range w.big {
		// A string's header and head come before it, so no piece is
		// empty.
		if _, err := conn.Write(w.b[off:r.at]); err != nil {
			return err
		}
		if _, err := conn.Write(unsafe.Slice(unsafe.StringData(r.s), len(r.s))); err != nil {
			return err
		}
		off = r.at
	}
	_, err := conn.Write(w.b[off:])
	return err
}

func appendHeader(b []byte, kind byte, n int) []byte {
	b = append(b, kind)
	b = strconv.AppendInt(b, int64(n), 10)
	return append(b, '\r', '\n')
}

func appendBulk(b []byte, s []byte) []byte {
	b = append(b, '$')
	b = strconv.AppendInt(b, int64(len(s)), 10)
	b = append(b, '\r', '\n')
	b = append(b, s...)
	return append(b, '\r', '\n')
}

func appendBulkString(b []byte, s string) []byte {
	b = append(b, '$')
	b = strconv.AppendInt(b, int64(len(s)), 10)
	b = append(b, '\r', '\n')
	b = append(b, s...)
	return append(b, '\r', '\n')
}

// appendArg writes one argument as a bulk string: strings and bytes as
// they are, numbers in decimal, booleans as 1 or 0, durations as whole
// seconds, and times as Unix seconds.
func appendArg(b []byte, arg any) ([]byte, error) {
	var scratch [32]byte
	switch v := arg.(type) {
	case string:
		return appendBulkString(b, v), nil
	case []byte:
		return appendBulk(b, v), nil
	case int:
		return appendBulk(b, strconv.AppendInt(scratch[:0], int64(v), 10)), nil
	case int8:
		return appendBulk(b, strconv.AppendInt(scratch[:0], int64(v), 10)), nil
	case int16:
		return appendBulk(b, strconv.AppendInt(scratch[:0], int64(v), 10)), nil
	case int32:
		return appendBulk(b, strconv.AppendInt(scratch[:0], int64(v), 10)), nil
	case int64:
		return appendBulk(b, strconv.AppendInt(scratch[:0], v, 10)), nil
	case uint:
		return appendBulk(b, strconv.AppendUint(scratch[:0], uint64(v), 10)), nil
	case uint8:
		return appendBulk(b, strconv.AppendUint(scratch[:0], uint64(v), 10)), nil
	case uint16:
		return appendBulk(b, strconv.AppendUint(scratch[:0], uint64(v), 10)), nil
	case uint32:
		return appendBulk(b, strconv.AppendUint(scratch[:0], uint64(v), 10)), nil
	case uint64:
		return appendBulk(b, strconv.AppendUint(scratch[:0], v, 10)), nil
	case float32:
		return appendFloat(b, float64(v), 32), nil
	case float64:
		return appendFloat(b, v, 64), nil
	case bool:
		if v {
			return appendBulkString(b, "1"), nil
		}
		return appendBulkString(b, "0"), nil
	case time.Duration:
		return appendBulk(b, strconv.AppendInt(scratch[:0], int64(v/time.Second), 10)), nil
	case time.Time:
		return appendBulk(b, strconv.AppendInt(scratch[:0], v.Unix(), 10)), nil
	case nil:
		return b, errors.New("nil is not an argument; send an empty string")
	case fmt.Stringer:
		return appendBulkString(b, v.String()), nil
	}
	return b, fmt.Errorf("cannot send a %T", arg)
}

func appendFloat(b []byte, f float64, bits int) []byte {
	switch {
	case math.IsInf(f, 1):
		return appendBulkString(b, "+inf")
	case math.IsInf(f, -1):
		return appendBulkString(b, "-inf")
	}
	var scratch [32]byte
	return appendBulk(b, strconv.AppendFloat(scratch[:0], f, 'g', -1, bits))
}

// reader reads replies.
type reader struct {
	r *bufio.Reader
	// elements counts the elements read in the current reply, against
	// maxElements, so that many small aggregates cannot add up to more.
	elements int
}

func (r *reader) line() ([]byte, error) {
	line, err := r.r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return nil, fmt.Errorf("%w: a line longer than %d bytes", ErrProtocol, r.r.Size())
		}
		return nil, err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return nil, fmt.Errorf("%w: a line without CRLF", ErrProtocol)
	}
	return line[:len(line)-2], nil
}

func parseInt(b []byte) (int64, error) {
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: bad number %q", ErrProtocol, truncate(b))
	}
	return n, nil
}

func truncate(b []byte) []byte {
	if len(b) > 32 {
		return b[:32]
	}
	return b
}

// reply reads one reply. An error reply comes back as an *Error value,
// not as the error, so that it can sit inside an array.
func (r *reader) reply() (any, error) {
	r.elements = 0
	return r.value(0)
}

func (r *reader) value(depth int) (any, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("%w: replies nested more than %d deep", ErrProtocol, maxDepth)
	}
	line, err := r.line()
	if err != nil {
		return nil, err
	}
	return r.valueOf(line, depth)
}

// valueOf reads the reply whose first line is line.
func (r *reader) valueOf(line []byte, depth int) (any, error) {
	if len(line) == 0 {
		return nil, fmt.Errorf("%w: an empty line", ErrProtocol)
	}
	kind, rest := line[0], line[1:]
	switch kind {
	case '+':
		if string(rest) == "OK" {
			return "OK", nil
		}
		return string(rest), nil
	case '-':
		return parseError(string(rest)), nil
	case ':':
		return parseInt(rest)
	case '_':
		return nil, nil
	case '#':
		switch string(rest) {
		case "t":
			return true, nil
		case "f":
			return false, nil
		}
		return nil, fmt.Errorf("%w: bad boolean", ErrProtocol)
	case ',':
		switch string(rest) {
		case "inf":
			return math.Inf(1), nil
		case "-inf":
			return math.Inf(-1), nil
		case "nan":
			return math.NaN(), nil
		}
		f, err := strconv.ParseFloat(string(rest), 64)
		if err != nil {
			return nil, fmt.Errorf("%w: bad double %q", ErrProtocol, truncate(rest))
		}
		return f, nil
	case '(':
		n, ok := new(big.Int).SetString(string(rest), 10)
		if !ok {
			return nil, fmt.Errorf("%w: bad big number", ErrProtocol)
		}
		return n, nil
	case '$', '!', '=':
		n, err := parseInt(rest)
		if err != nil {
			return nil, err
		}
		if n == -1 && kind == '$' {
			return nil, nil
		}
		if n < 0 || n > MaxBulkLen {
			return nil, fmt.Errorf("%w: a bulk string of %d bytes", ErrProtocol, n)
		}
		b, err := r.bulk(int(n))
		if err != nil {
			return nil, err
		}
		switch kind {
		case '!':
			return parseError(b), nil
		case '=':
			if len(b) < 4 || b[3] != ':' {
				return nil, fmt.Errorf("%w: bad verbatim string", ErrProtocol)
			}
			return Verbatim{Format: b[:3], Text: b[4:]}, nil
		}
		return b, nil
	case '*', '~', '>', '%', '|':
		n, err := parseInt(rest)
		if err != nil {
			return nil, err
		}
		if n == -1 && kind == '*' {
			return nil, nil
		}
		count := n
		if kind == '%' || kind == '|' {
			count = 2 * n
		}
		if n < 0 || count > maxElements || r.elements+int(count) > maxElements {
			return nil, fmt.Errorf("%w: an aggregate of %d elements", ErrProtocol, n)
		}
		r.elements += int(count)
		if kind == '%' || kind == '|' {
			m := make(Map, min(n, 1024))
			for range n {
				k, err := r.value(depth + 1)
				if err != nil {
					return nil, err
				}
				v, err := r.value(depth + 1)
				if err != nil {
					return nil, err
				}
				m[keyString(k)] = v
			}
			if kind == '|' {
				// Attributes describe the reply that follows them, which
				// is what the caller asked for.
				return r.value(depth)
			}
			return m, nil
		}
		items := make([]any, 0, min(n, 1024))
		for range n {
			v, err := r.value(depth + 1)
			if err != nil {
				return nil, err
			}
			items = append(items, v)
		}
		if kind == '>' {
			return Push(items), nil
		}
		return items, nil
	}
	return nil, fmt.Errorf("%w: unknown reply type %q", ErrProtocol, kind)
}

// bulkTrusted is how much of a bulk string's announced length is
// allocated before any of it arrives. A longer string grows as its data
// does, so that a server announcing MaxBulkLen and sending nothing costs
// no more than this.
const bulkTrusted = 16 << 20

// bulk reads n bytes and the CRLF after them as a string. A string that
// fits the read buffer is copied once, straight out of it. A longer one is
// read into memory of its own: what the buffer holds is copied, and the
// rest read from the socket straight into place, so that a large value
// costs one allocation and no copy beyond the kernel's.
func (r *reader) bulk(n int) (string, error) {
	if n+2 <= r.r.Size() {
		b, err := r.r.Peek(n + 2)
		if err != nil {
			return "", err
		}
		if b[n] != '\r' || b[n+1] != '\n' {
			return "", fmt.Errorf("%w: a bulk string without CRLF", ErrProtocol)
		}
		s := string(b[:n])
		_, _ = r.r.Discard(n + 2)
		return s, nil
	}
	buf := make([]byte, 0, min(n, bulkTrusted))
	for len(buf) < n {
		if len(buf) == cap(buf) {
			// Past what was trusted up front: double, as data arrives.
			buf = slices.Grow(buf, min(n-len(buf), cap(buf)))
		}
		// bufio hands over what it holds, then reads a request as large
		// as its buffer or larger straight into p.
		m, err := r.r.Read(buf[len(buf):min(cap(buf), n)])
		buf = buf[:len(buf)+m]
		if err != nil && len(buf) < n {
			return "", err
		}
	}
	crlf, err := r.r.Peek(2)
	if err != nil {
		return "", err
	}
	if crlf[0] != '\r' || crlf[1] != '\n' {
		return "", fmt.Errorf("%w: a bulk string without CRLF", ErrProtocol)
	}
	_, _ = r.r.Discard(2)
	// buf is never written again: it becomes the string, without a copy.
	return unsafe.String(unsafe.SliceData(buf), n), nil
}

func keyString(k any) string {
	switch k := k.(type) {
	case string:
		return k
	case int64:
		return strconv.FormatInt(k, 10)
	case float64:
		return strconv.FormatFloat(k, 'g', -1, 64)
	case bool:
		return strconv.FormatBool(k)
	case nil:
		return ""
	}
	return fmt.Sprint(k)
}

// reply is one reply: v, as reader.reply reads it, or, for a parser that
// reads a reply straight into a type, that value, with typed set. An error
// reply is an *Error in v either way.
type reply struct {
	v     any
	s     string
	m     map[string]string
	ss    []string
	typed bool
}

// parser reads one reply.
type parser func(r *reader) (reply, error)

func parseAny(r *reader) (reply, error) {
	v, err := r.reply()
	return reply{v: v}, err
}

// parseString reads a string reply into s without boxing it; anything else
// it leaves in v.
func parseString(r *reader) (reply, error) {
	r.elements = 0
	line, err := r.line()
	if err != nil {
		return reply{}, err
	}
	if len(line) > 0 {
		switch line[0] {
		case '+':
			return reply{s: string(line[1:]), typed: true}, nil
		case '$':
			n, err := parseInt(line[1:])
			if err != nil {
				return reply{}, err
			}
			if n >= 0 {
				if n > MaxBulkLen {
					return reply{}, fmt.Errorf("%w: a bulk string of %d bytes", ErrProtocol, n)
				}
				s, err := r.bulk(int(n))
				return reply{s: s, typed: true}, err
			}
		}
	}
	v, err := r.valueOf(line, 0)
	return reply{v: v}, err
}

// parseStringMap reads a map reply, or a RESP2 array of pairs, into m
// without an intermediate Map; anything else it leaves in v.
func parseStringMap(r *reader) (reply, error) {
	r.elements = 0
	line, err := r.line()
	if err != nil {
		return reply{}, err
	}
	if len(line) == 0 || (line[0] != '%' && line[0] != '*') {
		v, err := r.valueOf(line, 0)
		return reply{v: v}, err
	}
	n, err := parseInt(line[1:])
	if err != nil {
		return reply{}, err
	}
	if line[0] == '*' {
		if n == -1 {
			return reply{m: map[string]string{}, typed: true}, nil
		}
		if n%2 != 0 {
			return reply{}, fmt.Errorf("%w: an odd number of map elements", ErrProtocol)
		}
		n /= 2
	}
	if n < 0 || 2*n > maxElements {
		return reply{}, fmt.Errorf("%w: an aggregate of %d elements", ErrProtocol, n)
	}
	r.elements += int(2 * n)
	m := make(map[string]string, min(n, 1024))
	a := r.newArena()
	for range n {
		k, _, err := r.arenaString(&a)
		if err != nil {
			return reply{}, err
		}
		v, _, err := r.arenaString(&a)
		if err != nil {
			return reply{}, err
		}
		m[k] = v
	}
	return reply{m: m, typed: true}, nil
}

// parseStringSlice reads an array reply into ss, a nil element as an
// empty string; anything else it leaves in v.
func parseStringSlice(r *reader) (reply, error) {
	r.elements = 0
	line, err := r.line()
	if err != nil {
		return reply{}, err
	}
	if len(line) == 0 || line[0] != '*' {
		v, err := r.valueOf(line, 0)
		return reply{v: v}, err
	}
	n, err := parseInt(line[1:])
	if err != nil {
		return reply{}, err
	}
	if n == -1 {
		return reply{typed: true}, nil
	}
	if n < 0 || n > maxElements {
		return reply{}, fmt.Errorf("%w: an aggregate of %d elements", ErrProtocol, n)
	}
	r.elements += int(n)
	ss := make([]string, n)
	a := r.newArena()
	for i := range ss {
		if ss[i], _, err = r.arenaString(&a); err != nil {
			return reply{}, err
		}
	}
	return reply{ss: ss, typed: true}, nil
}

// arena hands out the bytes of an aggregate's strings from a few
// allocations instead of one each. A chunk that runs out is not grown but
// followed by another, so the strings already made stay where they are. A
// string of an aggregate keeps its chunk, the size of the aggregate at
// most, from being collected.
type arena struct{ buf []byte }

// newArena makes an arena whose first chunk is what the read buffer holds,
// up to 16 KiB: the whole aggregate, give or take the protocol, when it has
// all arrived and is small.
func (r *reader) newArena() arena {
	return arena{buf: make([]byte, 0, min(max(r.r.Buffered(), 64), 16<<10))}
}

// take returns n bytes of a.
func (a *arena) take(n int) []byte {
	if cap(a.buf)-len(a.buf) < n {
		a.buf = make([]byte, 0, max(n, min(2*cap(a.buf), maxLine)))
	}
	start := len(a.buf)
	a.buf = a.buf[:start+n]
	return a.buf[start : start+n : start+n]
}

// arenaString reads an element of an aggregate as a string, its bytes from
// a, reporting whether it was nil. A string larger than the read buffer
// gets memory of its own; anything that is not a string, what stringElem
// makes of it.
func (r *reader) arenaString(a *arena) (string, bool, error) {
	line, err := r.line()
	if err != nil {
		return "", false, err
	}
	if len(line) > 0 {
		switch line[0] {
		case '+':
			b := a.take(len(line) - 1)
			copy(b, line[1:])
			return unsafe.String(unsafe.SliceData(b), len(b)), false, nil
		case '$':
			n, err := parseInt(line[1:])
			if err != nil {
				return "", false, err
			}
			if n < 0 {
				return "", true, nil
			}
			if n > MaxBulkLen {
				return "", false, fmt.Errorf("%w: a bulk string of %d bytes", ErrProtocol, n)
			}
			if int(n)+2 > r.r.Size() {
				s, err := r.bulk(int(n))
				return s, false, err
			}
			p, err := r.r.Peek(int(n) + 2)
			if err != nil {
				return "", false, err
			}
			if p[n] != '\r' || p[n+1] != '\n' {
				return "", false, fmt.Errorf("%w: a bulk string without CRLF", ErrProtocol)
			}
			if n == 0 {
				_, _ = r.r.Discard(2)
				return "", false, nil
			}
			b := a.take(int(n))
			copy(b, p)
			_, _ = r.r.Discard(int(n) + 2)
			return unsafe.String(unsafe.SliceData(b), len(b)), false, nil
		case '_':
			return "", true, nil
		}
	}
	s, err := r.stringOf(line)
	return s, false, err
}

// stringElem reads an element of an aggregate as a string.
func (r *reader) stringElem() (string, error) {
	line, err := r.line()
	if err != nil {
		return "", err
	}
	if len(line) > 0 {
		switch line[0] {
		case '+':
			return string(line[1:]), nil
		case '$':
			n, err := parseInt(line[1:])
			if err != nil {
				return "", err
			}
			if n < 0 {
				return "", nil
			}
			if n > MaxBulkLen {
				return "", fmt.Errorf("%w: a bulk string of %d bytes", ErrProtocol, n)
			}
			return r.bulk(int(n))
		}
	}
	return r.stringOf(line)
}

// stringOf reads the element whose first line is line, which is not a
// string, as one: what it is, rather than give up on the connection
// mid-reply.
func (r *reader) stringOf(line []byte) (string, error) {
	v, err := r.valueOf(line, 1)
	if err != nil {
		return "", err
	}
	switch v := v.(type) {
	case nil:
		return "", nil
	case *Error:
		return v.Error(), nil
	}
	if s, err := String(v); err == nil {
		return s, nil
	}
	return fmt.Sprint(v), nil
}
