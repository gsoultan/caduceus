// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"bufio"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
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

// appendCommand writes a command as an array of bulk strings.
func appendCommand(b []byte, args []any) ([]byte, error) {
	b = append(b, '*')
	b = strconv.AppendInt(b, int64(len(args)), 10)
	b = append(b, '\r', '\n')
	for i, arg := range args {
		var err error
		if b, err = appendArg(b, arg); err != nil {
			return b, fmt.Errorf("redis: argument %d: %w", i, err)
		}
	}
	return b, nil
}

// appendCommands writes commands one after another.
func appendCommands(b []byte, cmds [][]any) ([]byte, error) {
	for _, cmd := range cmds {
		if len(cmd) == 0 {
			return b, errors.New("redis: an empty command")
		}
		var err error
		if b, err = appendCommand(b, cmd); err != nil {
			return b, err
		}
	}
	return b, nil
}

// appendStrings writes a command whose arguments are all strings, with no
// interface values to box.
func appendStrings(b []byte, args ...string) []byte {
	b = appendHeader(b, '*', len(args))
	for _, a := range args {
		b = appendBulkString(b, a)
	}
	return b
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

// bulk reads n bytes and the CRLF after them as a string. A string that
// fits the read buffer is copied once, straight out of it; a longer one
// grows as data arrives rather than trusting n up front.
func (r *reader) bulk(n int) (string, error) {
	var s string
	if n+2 <= r.r.Size() {
		b, err := r.r.Peek(n + 2)
		if err != nil {
			return "", err
		}
		if b[n] != '\r' || b[n+1] != '\n' {
			return "", fmt.Errorf("%w: a bulk string without CRLF", ErrProtocol)
		}
		s = string(b[:n])
		_, _ = r.r.Discard(n + 2)
		return s, nil
	}
	var sb strings.Builder
	sb.Grow(min(n, 64<<10))
	for sb.Len() < n {
		chunk, err := r.r.Peek(min(n-sb.Len(), r.r.Size()))
		if len(chunk) == 0 && err != nil {
			return "", err
		}
		sb.Write(chunk)
		_, _ = r.r.Discard(len(chunk))
	}
	var crlf [2]byte
	if _, err := readFull(r.r, crlf[:]); err != nil {
		return "", err
	}
	if crlf != [2]byte{'\r', '\n'} {
		return "", fmt.Errorf("%w: a bulk string without CRLF", ErrProtocol)
	}
	return sb.String(), nil
}

func readFull(r *bufio.Reader, b []byte) (int, error) {
	n := 0
	for n < len(b) {
		m, err := r.Read(b[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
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
	for range n {
		k, err := r.stringElem()
		if err != nil {
			return reply{}, err
		}
		v, err := r.stringElem()
		if err != nil {
			return reply{}, err
		}
		m[k] = v
	}
	return reply{m: m, typed: true}, nil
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
	v, err := r.valueOf(line, 1)
	if err != nil {
		return "", err
	}
	// Not a string: say what it is rather than give up on the connection
	// mid-reply.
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
