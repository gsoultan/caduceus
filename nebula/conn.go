// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package nebula

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/connpool"
	"github.com/gsoultan/caduceus/internal/liveness"
	"github.com/gsoultan/caduceus/internal/sockio"
	"github.com/gsoultan/caduceus/internal/thrift"
)

// ErrInvalidConnString is a connection string that does not parse. It never
// quotes the string, which may hold a password.
var ErrInvalidConnString = errors.New("nebula: invalid connection string")

// ErrClosed is a connection or client used after Close, or a connection
// that a failure closed.
var ErrClosed = errors.New("nebula: closed")

// Config is how to reach NebulaGraph's graph service.
type Config struct {
	// Addresses are the graphd servers, host:port each; new connections
	// take them in turn, and move on from one that does not answer.
	Addresses []string
	// User and Password log in.
	User     string
	Password string
	// Space is the graph space each session starts in, if set.
	Space string
	// TLS, if set, connects over TLS.
	TLS *tls.Config
	// MaxMessageSize bounds a reply; zero means 256 MiB.
	MaxMessageSize int64
	// ConnectTimeout bounds a connection's dial and login, if the context
	// has no earlier deadline; zero means ten seconds.
	ConnectTimeout time.Duration
	// DialContext, if set, opens connections.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)
	// Limits are the pool's.
	Limits connpool.Limits

	next atomic.Uint32
}

func (c *Config) maxMessageSize() int64 {
	if c.MaxMessageSize > 0 {
		return c.MaxMessageSize
	}
	return 256 << 20
}

func validHost(h string) bool {
	if h == "" {
		return false
	}
	for _, r := range h {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '.', r == '-', r == '_', r == ':', r == '%':
		default:
			return false
		}
	}
	if ip, _, _ := strings.Cut(h, "%"); strings.Contains(h, ":") && net.ParseIP(ip) == nil {
		return false
	}
	return true
}

// ParseConfig parses a connection string:
//
//	nebula://user:password@host1:9669,host2:9669/space?connect_timeout=5s
//
// nebulas:// is TLS. The options are connect_timeout, max_message_size,
// tls (insecure to skip checking the certificate) and the pool_* options.
// The port is 9669 if left out.
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as nebula://", ErrInvalidConnString)
	}
	c := &Config{}
	switch strings.ToLower(scheme) {
	case "nebula":
	case "nebulas":
		c.TLS = &tls.Config{}
	default:
		return nil, fmt.Errorf("%w: unknown scheme", ErrInvalidConnString)
	}
	rest, query, _ := strings.Cut(rest, "?")
	authority, path, _ := strings.Cut(rest, "/")
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		user, pass, _ := strings.Cut(authority[:at], ":")
		var err error
		if c.User, err = url.PathUnescape(user); err != nil {
			return nil, fmt.Errorf("%w: the user is not escaped properly", ErrInvalidConnString)
		}
		if c.Password, err = url.PathUnescape(pass); err != nil {
			return nil, fmt.Errorf("%w: the password is not escaped properly", ErrInvalidConnString)
		}
		authority = authority[at+1:]
	}
	space, err := url.PathUnescape(strings.Trim(path, "/"))
	if err != nil || strings.ContainsAny(space, "/`\r\n") {
		return nil, fmt.Errorf("%w: the path is the space", ErrInvalidConnString)
	}
	c.Space = space
	var first string
	for _, a := range strings.Split(authority, ",") {
		host, port := a, "9669"
		if h, p, err := net.SplitHostPort(a); err == nil {
			host, port = h, p
		} else if strings.HasPrefix(a, "[") && strings.HasSuffix(a, "]") {
			host = a[1 : len(a)-1]
		}
		if !validHost(host) {
			return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
		}
		if n, err := strconv.Atoi(port); err != nil || n <= 0 || n > 65535 {
			return nil, fmt.Errorf("%w: invalid port", ErrInvalidConnString)
		}
		if first == "" {
			first = host
		}
		c.Addresses = append(c.Addresses, net.JoinHostPort(host, port))
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid options", ErrInvalidConnString)
	}
	for key, vs := range values {
		v := vs[len(vs)-1]
		if ok, err := c.Limits.Setting(key, v); ok {
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidConnString, err)
			}
			continue
		}
		switch key {
		case "connect_timeout":
			d, err := time.ParseDuration(v)
			if err != nil || d < 0 {
				return nil, fmt.Errorf("%w: invalid connect_timeout", ErrInvalidConnString)
			}
			c.ConnectTimeout = d
		case "max_message_size":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("%w: invalid max_message_size", ErrInvalidConnString)
			}
			c.MaxMessageSize = n
		case "tls":
			switch v {
			case "insecure":
				if c.TLS == nil {
					c.TLS = &tls.Config{}
				}
				c.TLS.InsecureSkipVerify = true
			case "true", "1":
				if c.TLS == nil {
					c.TLS = &tls.Config{}
				}
			default:
				return nil, fmt.Errorf("%w: invalid tls", ErrInvalidConnString)
			}
		default:
			return nil, fmt.Errorf("%w: unknown option %q", ErrInvalidConnString, key)
		}
	}
	if c.TLS != nil && len(c.Addresses) == 1 {
		c.TLS.ServerName = first
	}
	return c, nil
}

// tlsFor is config for a connection to addr: with no server name of its
// own, as when there are several addresses, it verifies addr's host, which
// a config with none cannot, and would refuse every handshake.
func tlsFor(config *tls.Config, addr string) *tls.Config {
	if config.ServerName != "" || config.InsecureSkipVerify {
		return config
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return config
	}
	c := config.Clone()
	c.ServerName = host
	return c
}

// Error codes, as the graph service reports them.
const (
	CodeBadUsernamePassword = -1001
	CodeSessionInvalid      = -1002
	CodeSessionTimeout      = -1003
	CodeSyntaxError         = -1004
	CodeExecutionError      = -1005
	CodeStatementEmpty      = -1006
	CodeBadPermission       = -1008
	CodeSemanticError       = -1009
	CodeTooManyConnections  = -1010
	CodePartialSucceeded    = -1011
)

// Error is an error the graph service reported.
type Error struct {
	// Code is the error code, such as CodeSyntaxError.
	Code int32
	// Message is the server's message, trimmed to 4,000 bytes.
	Message string
}

func (e *Error) Error() string {
	msg := e.Message
	if msg == "" {
		msg = "the server reported an error"
	}
	return fmt.Sprintf("nebula: %s (error %d)", msg, e.Code)
}

// sessionLost reports whether err is a session the server no longer
// has, so that the statement never ran.
func sessionLost(err error) bool {
	var e *Error
	return errors.As(err, &e) && (e.Code == CodeSessionInvalid || e.Code == CodeSessionTimeout)
}

// ConnError is a failure to reach the server or to talk to it.
type ConnError struct {
	Op  string
	Err error
}

func (e *ConnError) Error() string { return "nebula: " + e.Op + ": " + e.Err.Error() }
func (e *ConnError) Unwrap() error { return e.Err }

func trim(s string) string {
	const limit = 4000
	if len(s) > limit {
		cut := limit
		for cut > 0 && s[cut]&0xc0 == 0x80 {
			cut--
		}
		s = s[:cut] + "…"
	}
	return s
}

// frameReader reads framed transport frames' payloads as one stream.
type frameReader struct {
	r    *bufio.Reader
	left int
	max  int64
}

func (f *frameReader) Read(p []byte) (int, error) {
	for f.left == 0 {
		var h [4]byte
		if _, err := io.ReadFull(f.r, h[:]); err != nil {
			return 0, err
		}
		n := binary.BigEndian.Uint32(h[:])
		if int64(n) > f.max {
			return 0, thrift.ErrTooLarge
		}
		f.left = int(n)
	}
	if len(p) > f.left {
		p = p[:f.left]
	}
	n, err := f.r.Read(p)
	f.left -= n
	return n, err
}

// Conn is one session on the graph service, over the framed Thrift
// binary protocol. It is not safe for concurrent use; Client is.
type Conn struct {
	config  *Config
	conn    net.Conn
	socket  net.Conn
	raw     *bufio.Reader
	frames  *frameReader
	in      *bufio.Reader
	reader  *thrift.Reader
	w       watcher
	out     thrift.Writer
	seq     int32
	broken  error
	session int64
	// TimeZone is the server's time zone name, and TimeZoneOffset its
	// offset from UTC in seconds, as the login reported them.
	TimeZone       string
	TimeZoneOffset int32
	space          string
	// home is the space the session started in.
	home string
}

// Connect opens a connection and a session.
func Connect(ctx context.Context, config *Config) (*Conn, error) {
	if config == nil || len(config.Addresses) == 0 {
		return nil, fmt.Errorf("%w: no address", ErrInvalidConnString)
	}
	timeout := config.ConnectTimeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	dial := config.DialContext
	if dial == nil {
		dial = (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext
	}
	// Take the addresses in turn, starting with the next one.
	// In uint32: an int of a count past 1<<31 is negative where int is 32
	// bits wide, and would index before the first address.
	start := int((config.next.Add(1) - 1) % uint32(len(config.Addresses)))
	var raw net.Conn
	var err error
	var addr string
	for i := range config.Addresses {
		addr = config.Addresses[(start+i)%len(config.Addresses)]
		if raw, err = dial(ctx, "tcp", addr); err == nil || ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		return nil, &ConnError{Op: "dial", Err: err}
	}
	raw = sockio.Wrap(raw)
	conn := raw
	if config.TLS != nil {
		tc := tls.Client(raw, tlsFor(config.TLS, addr))
		if err := tc.HandshakeContext(ctx); err != nil {
			raw.Close()
			return nil, &ConnError{Op: "tls handshake", Err: err}
		}
		conn = tc
	}
	c := &Conn{config: config, conn: conn, socket: raw}
	// Frame headers come through a small buffer; the payloads, read in large
	// pieces, pass it by on their way to the 64 KiB one.
	c.raw = bufio.NewReaderSize(conn, 4<<10)
	c.frames = &frameReader{r: c.raw, max: config.maxMessageSize()}
	c.in = bufio.NewReaderSize(c.frames, 64<<10)
	c.reader = thrift.NewReader(c.in, config.maxMessageSize())
	if err := c.authenticate(ctx); err != nil {
		conn.Close()
		return nil, err
	}
	if config.Space != "" {
		if _, err := c.Execute(ctx, "USE "+quoteName(config.Space), nil); err != nil {
			c.Close(ctx)
			return nil, err
		}
	}
	c.home = c.space
	return c, nil
}

// quoteName quotes a name in backquotes.
func quoteName(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "") + "`"
}

func (c *Conn) fail(err error) error {
	if c.broken == nil {
		c.broken = fmt.Errorf("%w: %w", ErrClosed, err)
		c.conn.Close()
	}
	return err
}

// call sends a call whose arguments args writes and returns the reply's
// success struct. A oneway call reads no reply.
func (c *Conn) call(ctx context.Context, method string, oneway bool, args func(w *thrift.Writer)) (thrift.Fields, error) {
	if c.broken != nil {
		return nil, c.broken
	}
	c.seq++
	seq := c.seq
	w := &c.out
	w.B = append(w.B[:0], 0, 0, 0, 0)
	typ := thrift.Call
	if oneway {
		typ = thrift.Oneway
	}
	w.MessageBegin(method, typ, seq)
	args(w)
	w.FieldStop()
	binary.BigEndian.PutUint32(w.B, uint32(len(w.B)-4))
	if err := c.w.start(ctx, c.conn); err != nil {
		return nil, err
	}
	var result thrift.Fields
	err := func() error {
		if _, err := c.conn.Write(w.B); err != nil {
			return err
		}
		if oneway {
			return nil
		}
		c.reader.Reset()
		s, err := c.reader.Reply(method, seq)
		if err != nil {
			return err
		}
		if c.in.Buffered() > 0 || c.frames.left > 0 {
			return fmt.Errorf("%w: bytes after the reply", thrift.ErrProtocol)
		}
		result = s
		return nil
	}()
	if cap(w.B) > 1<<20 {
		w.B = nil
	}
	var werr error
	if err != nil {
		werr = c.w.err()
	}
	c.w.finish(c.conn)
	if err != nil {
		var app *thrift.AppError
		if errors.As(err, &app) {
			return nil, fmt.Errorf("nebula: %s: %w", method, err)
		}
		if werr != nil {
			err = werr
		} else if !errors.Is(err, thrift.ErrProtocol) && !errors.Is(err, thrift.ErrTooLarge) {
			err = &ConnError{Op: method, Err: err}
		}
		return nil, c.fail(err)
	}
	if oneway {
		return nil, nil
	}
	resp := result.Struct(0)
	if resp == nil {
		return nil, c.fail(fmt.Errorf("%w: %s replied without a result", thrift.ErrProtocol, method))
	}
	return resp, nil
}

func (c *Conn) authenticate(ctx context.Context) error {
	resp, err := c.call(ctx, "authenticate", false, func(w *thrift.Writer) {
		w.Field(thrift.String, 1)
		w.String(c.config.User)
		w.Field(thrift.String, 2)
		w.String(c.config.Password)
	})
	if err != nil {
		return err
	}
	if code, _ := resp.Int(1); code != 0 {
		return &Error{Code: int32(code), Message: trim(resp.Str(2))}
	}
	id, ok := resp.Int(3)
	if !ok {
		return fmt.Errorf("%w: a login without a session", thrift.ErrProtocol)
	}
	c.session = id
	if off, ok := resp.Int(4); ok {
		c.TimeZoneOffset = int32(off)
	}
	c.TimeZone = resp.Str(5)
	return nil
}

// Close signs out and closes the connection.
func (c *Conn) Close(ctx context.Context) error {
	if c.broken != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	_, _ = c.call(ctx, "signout", true, func(w *thrift.Writer) {
		w.Field(thrift.I64, 1)
		w.I64(c.session)
	})
	cancel()
	c.broken = ErrClosed
	return c.conn.Close()
}

func (c *Conn) check() error {
	if c.broken != nil {
		return c.broken
	}
	if c.in.Buffered() > 0 || c.raw.Buffered() > 0 {
		return liveness.ErrUnasked
	}
	return liveness.Check(c.conn, c.socket)
}

// Space is the session's current graph space, as the last statement left
// it.
func (c *Conn) Space() string { return c.space }

// ResultSet is a statement's results.
type ResultSet struct {
	// Columns are the columns' names.
	Columns []string
	// Rows are the rows, each a value per column; see Execute for the
	// values' types.
	Rows [][]any
	// Space is the session's graph space after the statement.
	Space string
	// Latency is how long the server took.
	Latency time.Duration
	// Partial is set when the statement succeeded on some partitions
	// only; Warning then has the server's message.
	Partial bool
	Warning string
	// Plan is the plan's description, for EXPLAIN and PROFILE, as the
	// server's own structure.
	Plan any
}

// Execute runs an nGQL statement, with parameters for the $names in it
// if params is not nil, and returns its results.
//
// Values come back as nil for NULL (Null for NULLs with a reason, such as
// NaN or BAD_TYPE), bool, int64, float64, string, Date, Time, time.Time
// for DATETIME (in UTC), Duration, Vertex, Edge, Path, []any for lists and
// sets, map[string]any for maps, *ResultSet for a nested data set and
// Geography. Parameters take the same Go types, and other integer and
// float types.
func (c *Conn) Execute(ctx context.Context, stmt string, params map[string]any) (*ResultSet, error) {
	var encoded []func(w *thrift.Writer)
	var keys []string
	for k, v := range params {
		e, err := encodeValue(v, 0)
		if err != nil {
			return nil, fmt.Errorf("nebula: parameter %q: %w", k, err)
		}
		keys = append(keys, k)
		encoded = append(encoded, e)
	}
	method := "execute"
	if params != nil {
		method = "executeWithParameter"
	}
	resp, err := c.call(ctx, method, false, func(w *thrift.Writer) {
		w.Field(thrift.I64, 1)
		w.I64(c.session)
		w.Field(thrift.String, 2)
		w.String(stmt)
		if params != nil {
			w.Field(thrift.Map, 3)
			w.MapBegin(thrift.String, thrift.Struct, len(keys))
			for i, k := range keys {
				w.String(k)
				encoded[i](w)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	rs := &ResultSet{Space: resp.Str(4)}
	if us, ok := resp.Int(2); ok {
		rs.Latency = time.Duration(us) * time.Microsecond
	}
	c.space = rs.Space
	code, _ := resp.Int(1)
	switch code {
	case 0:
	case CodePartialSucceeded:
		rs.Partial, rs.Warning = true, trim(resp.Str(5))
	default:
		e := &Error{Code: int32(code), Message: trim(resp.Str(5))}
		if sessionLost(e) {
			// Nothing more will work on this session.
			c.fail(e)
		}
		return nil, e
	}
	if data := resp.Struct(3); data != nil {
		var d decoder
		set, err := d.dataSet(data)
		if err != nil {
			return nil, c.fail(err)
		}
		rs.Columns, rs.Rows = set.Columns, set.Rows
	}
	if plan := resp.Struct(6); plan != nil {
		rs.Plan = plainPlan(plan)
	}
	return rs, nil
}

// plainPlan turns the plan's Thrift struct into maps by field id, with
// strings for binaries, for printing.
func plainPlan(v any) any {
	switch x := v.(type) {
	case thrift.Fields:
		m := make(map[int16]any, len(x))
		for k, f := range x {
			m[k] = plainPlan(f)
		}
		return m
	case []thrift.Fields:
		out := make([]any, len(x))
		for i, f := range x {
			out[i] = plainPlan(f)
		}
		return out
	case [][]byte:
		out := make([]string, len(x))
		for i, b := range x {
			out[i] = string(b)
		}
		return out
	case []byte:
		return string(x)
	}
	return v
}

// Ping checks that the session still works, with a statement that touches
// no data.
func (c *Conn) Ping(ctx context.Context) error {
	_, err := c.Execute(ctx, "YIELD 1", nil)
	return err
}
