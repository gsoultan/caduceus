// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package gremlin

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/internal/connpool"
	"github.com/gsoultan/caduceus/internal/liveness"
	"github.com/gsoultan/caduceus/internal/sockio"
)

// ErrInvalidConnString is a connection string that does not parse. It never
// quotes the string, which may hold a password.
var ErrInvalidConnString = errors.New("gremlin: invalid connection string")

// ErrClosed is a connection or client used after Close, or a connection
// that a failure closed.
var ErrClosed = errors.New("gremlin: closed")

// Config is how to reach a Gremlin server.
type Config struct {
	// Address is host:port.
	Address string
	// Path is the WebSocket's path, /gremlin if empty.
	Path string
	// User and Password answer the server's SASL PLAIN challenge, for
	// servers with authentication on.
	User     string
	Password string
	// TraversalSource is the traversal source scripts know as g; empty
	// leaves the server's own.
	TraversalSource string
	// EvaluationTimeout, if positive, bounds each script on the server.
	EvaluationTimeout time.Duration
	// TLS, if set, connects over TLS (wss).
	TLS *tls.Config
	// Header is sent with the WebSocket upgrade.
	Header http.Header
	// Sign, if set, is called on the upgrade request just before it is
	// sent, for schemes such as Amazon Neptune's IAM authentication,
	// which signs the request with AWS Signature Version 4.
	Sign func(req *http.Request) error
	// MaxMessageSize bounds a reply message; zero means 64 MiB.
	MaxMessageSize int64
	// MaxResultSize bounds the replies Submit collects, all together;
	// zero means 256 MiB. Stream has no such bound.
	MaxResultSize int64
	// ConnectTimeout bounds a connection's dial and upgrade, if the
	// context has no earlier deadline; zero means ten seconds.
	ConnectTimeout time.Duration
	// DialContext, if set, opens the connection.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)
	// Limits are the pool's.
	Limits connpool.Limits
}

func (c *Config) maxMessageSize() int64 {
	if c.MaxMessageSize > 0 {
		return c.MaxMessageSize
	}
	return 64 << 20
}

func (c *Config) maxResultSize() int64 {
	if c.MaxResultSize > 0 {
		return c.MaxResultSize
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
//	gremlin://user:password@host:8182/gremlin?traversal_source=g&evaluation_timeout=30s
//
// gremlins://, wss:// and https:// are TLS, ws:// and http:// are not. The
// options are traversal_source, evaluation_timeout, max_message_size,
// max_result_size, connect_timeout, tls (insecure to skip checking the
// certificate) and the pool_* options. The port is 8182 if left out.
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as gremlin://", ErrInvalidConnString)
	}
	c := &Config{}
	switch strings.ToLower(scheme) {
	case "gremlin", "ws", "http":
	case "gremlins", "wss", "https":
		c.TLS = &tls.Config{}
	default:
		return nil, fmt.Errorf("%w: unknown scheme", ErrInvalidConnString)
	}
	rest, query, _ := strings.Cut(rest, "?")
	authority, path, hasPath := strings.Cut(rest, "/")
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
	if hasPath && path != "" {
		p, err := url.PathUnescape(path)
		if err != nil || strings.ContainsAny(p, "\r\n #") {
			return nil, fmt.Errorf("%w: invalid path", ErrInvalidConnString)
		}
		c.Path = "/" + p
	}
	host, port := authority, "8182"
	if h, p, err := net.SplitHostPort(authority); err == nil {
		host, port = h, p
	} else if strings.HasPrefix(authority, "[") && strings.HasSuffix(authority, "]") {
		host = authority[1 : len(authority)-1]
	}
	if !validHost(host) {
		return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
	}
	if n, err := strconv.Atoi(port); err != nil || n <= 0 || n > 65535 {
		return nil, fmt.Errorf("%w: invalid port", ErrInvalidConnString)
	}
	c.Address = net.JoinHostPort(host, port)
	if c.TLS != nil {
		c.TLS.ServerName = host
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
		case "traversal_source":
			c.TraversalSource = v
		case "evaluation_timeout", "connect_timeout":
			d, err := time.ParseDuration(v)
			if err != nil || d < 0 {
				return nil, fmt.Errorf("%w: invalid %s", ErrInvalidConnString, key)
			}
			if key == "connect_timeout" {
				c.ConnectTimeout = d
			} else {
				c.EvaluationTimeout = d
			}
		case "max_message_size", "max_result_size":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("%w: invalid %s", ErrInvalidConnString, key)
			}
			if key == "max_message_size" {
				c.MaxMessageSize = n
			} else {
				c.MaxResultSize = n
			}
		case "tls":
			switch v {
			case "insecure":
				if c.TLS == nil {
					c.TLS = &tls.Config{ServerName: host}
				}
				c.TLS.InsecureSkipVerify = true
			case "true", "1":
				if c.TLS == nil {
					c.TLS = &tls.Config{ServerName: host}
				}
			default:
				return nil, fmt.Errorf("%w: invalid tls", ErrInvalidConnString)
			}
		default:
			return nil, fmt.Errorf("%w: unknown option %q", ErrInvalidConnString, key)
		}
	}
	if _, err := c.endpoint(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Config) endpoint() (*url.URL, error) {
	host, _, err := net.SplitHostPort(c.Address)
	if err != nil || !validHost(host) {
		return nil, fmt.Errorf("%w: invalid address", ErrInvalidConnString)
	}
	scheme := "ws"
	if c.TLS != nil {
		scheme = "wss"
	}
	p := c.Path
	if p == "" {
		p = "/gremlin"
	}
	u := &url.URL{Scheme: scheme, Host: c.Address, Path: p}
	if _, err := url.Parse(u.String()); err != nil {
		return nil, fmt.Errorf("%w: invalid address", ErrInvalidConnString)
	}
	return u, nil
}

// Error is a failure the server reported.
type Error struct {
	// Code is the response status, such as 597 for a script that failed,
	// 598 for one that timed out or 401 for a refused login.
	Code int
	// Message is the server's message, trimmed to 4,000 bytes.
	Message string
	// Exceptions are the Java exceptions' classes, outermost first, when
	// the server names them.
	Exceptions []string
}

func (e *Error) Error() string {
	msg := e.Message
	if msg == "" {
		msg = "the server reported an error"
	}
	return fmt.Sprintf("gremlin: %s (%d)", msg, e.Code)
}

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

// ConnError is a failure to reach the server or to talk to it.
type ConnError struct {
	Op  string
	Err error
}

func (e *ConnError) Error() string { return "gremlin: " + e.Op + ": " + e.Err.Error() }
func (e *ConnError) Unwrap() error { return e.Err }

// Conn is one WebSocket connection to a Gremlin server. It runs one
// request at a time and is not safe for concurrent use; Client is.
type Conn struct {
	config *Config
	conn   net.Conn
	socket net.Conn
	in     *bufio.Reader
	out    []byte
	w      watcher
	broken error
	pongs  int
}

// Connect opens a connection.
func Connect(ctx context.Context, config *Config) (*Conn, error) {
	if config == nil || config.Address == "" {
		return nil, fmt.Errorf("%w: no address", ErrInvalidConnString)
	}
	u, err := config.endpoint()
	if err != nil {
		return nil, err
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
	raw, err := dial(ctx, "tcp", config.Address)
	if err != nil {
		return nil, &ConnError{Op: "dial", Err: err}
	}
	raw = sockio.Wrap(raw)
	conn := raw
	if config.TLS != nil {
		tc := tls.Client(raw, config.TLS)
		if err := tc.HandshakeContext(ctx); err != nil {
			raw.Close()
			return nil, &ConnError{Op: "tls handshake", Err: err}
		}
		conn = tc
	}
	c := &Conn{config: config, conn: conn, socket: raw, in: bufio.NewReaderSize(conn, 64<<10)}
	if err := c.w.start(ctx, conn); err != nil {
		conn.Close()
		return nil, err
	}
	err = c.upgrade(u)
	var werr error
	if err != nil {
		werr = c.w.err()
	}
	c.w.finish(conn)
	if err != nil {
		conn.Close()
		if werr != nil {
			return nil, werr
		}
		var e *Error
		if errors.As(err, &e) {
			return nil, err
		}
		return nil, &ConnError{Op: "upgrade", Err: err}
	}
	return c, nil
}

func (c *Conn) upgrade(u *url.URL) error {
	req := &http.Request{
		Method:     http.MethodGet,
		URL:        u,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     make(http.Header),
		Host:       u.Host,
	}
	for k, vs := range c.config.Header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	key, err := upgradeHeaders(req)
	if err != nil {
		return err
	}
	if c.config.Sign != nil {
		if err := c.config.Sign(req); err != nil {
			return fmt.Errorf("signing the upgrade: %w", err)
		}
	}
	return handshake(c.conn, c.in, req, key)
}

func (c *Conn) fail(err error) error {
	if c.broken == nil {
		c.broken = fmt.Errorf("%w: %w", ErrClosed, err)
		c.conn.Close()
	}
	return err
}

// Close closes the connection.
func (c *Conn) Close(context.Context) error {
	if c.broken != nil {
		return nil
	}
	c.broken = ErrClosed
	_ = c.conn.SetWriteDeadline(time.Now().Add(time.Second))
	_, _ = writeFrame(c.conn, nil, opClose, []byte{0x03, 0xe8}) // 1000, normal
	return c.conn.Close()
}

func (c *Conn) check() error {
	if c.broken != nil {
		return c.broken
	}
	if c.in.Buffered() > 0 {
		return liveness.ErrUnasked
	}
	return liveness.Check(c.conn, c.socket)
}

// begin and end bracket an exchange with the context watched.
func (c *Conn) begin(ctx context.Context) error {
	if c.broken != nil {
		return c.broken
	}
	return c.w.start(ctx, c.conn)
}

func (c *Conn) end(err error) error {
	var werr error
	if err != nil {
		werr = c.w.err()
	}
	c.w.finish(c.conn)
	if err == nil {
		return nil
	}
	var e *Error
	if errors.As(err, &e) {
		return err
	}
	var ce *callerError
	if errors.As(err, &ce) {
		return ce.err
	}
	if werr != nil {
		err = werr
	} else if !errors.Is(err, ErrProtocol) && !errors.Is(err, ErrTooLarge) {
		var ce *CloseError
		if !errors.As(err, &ce) {
			err = &ConnError{Op: "request", Err: err}
		}
	}
	return c.fail(err)
}

// Ping sends a WebSocket ping and waits for the pong.
func (c *Conn) Ping(ctx context.Context) (err error) {
	if err := c.begin(ctx); err != nil {
		return err
	}
	defer func() { err = c.end(err) }()
	want := c.pongs + 1
	if c.out, err = writeFrame(c.conn, c.out, opPing, []byte("caduceus")); err != nil {
		return err
	}
	for c.pongs < want {
		f, err := readFrameHeader(c.in)
		if err != nil {
			return err
		}
		if f.op < opClose {
			return fmt.Errorf("%w: a data frame while waiting for a pong", ErrProtocol)
		}
		payload := make([]byte, f.length)
		if _, err := io.ReadFull(c.in, payload); err != nil {
			return err
		}
		switch f.op {
		case opPong:
			c.pongs++
		case opPing:
			if c.out, err = writeFrame(c.conn, c.out, opPong, payload); err != nil {
				return err
			}
		case opClose:
			return &CloseError{Code: 1005}
		}
	}
	return nil
}

func requestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

const mimeType = "application/vnd.gremlin-v3.0+json"

// send writes a request as a binary frame, prefixed by its MIME type.
func (c *Conn) send(id, op string, args map[string]any) error {
	body, err := json.Marshal(map[string]any{
		"requestId": typedValue("g:UUID", id),
		"op":        op,
		"processor": "",
		"args":      args,
	})
	if err != nil {
		return err
	}
	msg := make([]byte, 0, 1+len(mimeType)+len(body))
	msg = append(msg, byte(len(mimeType)))
	msg = append(msg, mimeType...)
	msg = append(msg, body...)
	c.out, err = writeFrame(c.conn, c.out, opBinary, msg)
	clear(msg)
	return err
}

// response is a reply message.
type response struct {
	RequestID string `json:"requestId"`
	Status    struct {
		Code       int             `json:"code"`
		Message    string          `json:"message"`
		Attributes json.RawMessage `json:"attributes"`
	} `json:"status"`
	Result struct {
		Data json.RawMessage `json:"data"`
	} `json:"result"`
}

// Response statuses.
const (
	statusSuccess        = 200
	statusNoContent      = 204
	statusPartialContent = 206
	statusAuthenticate   = 407
)

// exceptions reads the status attributes' exception classes.
func exceptions(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return nil
	}
	var d decoder
	attrs, err := d.decode(v)
	if err != nil {
		return nil
	}
	var list any
	switch m := attrs.(type) {
	case map[any]any:
		list = m["exceptions"]
	case map[string]any:
		list = m["exceptions"]
	}
	items, _ := list.([]any)
	var out []string
	for _, e := range items {
		if s, ok := e.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// Stream runs a script, with bindings for its variables, and calls fn for
// each result as the server's batches arrive. If fn returns an error, the
// rest of the results are read and dropped, and that error is returned.
// Bindings may be nil, bool, string, the integer and float types,
// *big.Int, time.Time, []byte, and slices and maps of those.
func (c *Conn) Stream(ctx context.Context, script string, bindings map[string]any, fn func(any) error) (err error) {
	return c.run(ctx, script, bindings, fn, 0)
}

// Submit runs a script and returns all its results; see Stream.
func (c *Conn) Submit(ctx context.Context, script string, bindings map[string]any) ([]any, error) {
	var out []any
	err := c.run(ctx, script, bindings, func(v any) error {
		out = append(out, v)
		return nil
	}, c.config.maxResultSize())
	return out, err
}

func (c *Conn) args(script string, bindings map[string]any) (map[string]any, error) {
	args := map[string]any{"gremlin": script, "language": "gremlin-groovy"}
	if len(bindings) > 0 {
		b := make(map[string]any, len(bindings))
		for k, v := range bindings {
			e, err := encode(v, 0)
			if err != nil {
				return nil, fmt.Errorf("gremlin: binding %q: %w", k, err)
			}
			b[k] = e
		}
		args["bindings"] = b
	}
	if c.config.TraversalSource != "" {
		args["aliases"] = map[string]any{"g": c.config.TraversalSource}
	}
	if c.config.EvaluationTimeout > 0 {
		args["evaluationTimeout"] = typedValue("g:Int64", c.config.EvaluationTimeout.Milliseconds())
	}
	return args, nil
}

func (c *Conn) run(ctx context.Context, script string, bindings map[string]any, fn func(any) error, limit int64) (err error) {
	args, err := c.args(script, bindings)
	if err != nil {
		return err
	}
	if err := c.begin(ctx); err != nil {
		return err
	}
	defer func() { err = c.end(err) }()
	id := requestID()
	if err := c.send(id, "eval", args); err != nil {
		return err
	}
	var fnErr error
	var total int64
	authenticated := false
	for {
		msg, err := c.readMessage()
		if err != nil {
			return err
		}
		total += int64(len(msg))
		if limit > 0 && total > limit {
			return fmt.Errorf("%w: the results are over %d bytes; use Stream", ErrTooLarge, limit)
		}
		var r response
		if err := json.Unmarshal(msg, &r); err != nil {
			return fmt.Errorf("%w: a reply that is not JSON", ErrProtocol)
		}
		if r.RequestID != id {
			return fmt.Errorf("%w: a reply to another request", ErrProtocol)
		}
		switch r.Status.Code {
		case statusAuthenticate:
			if authenticated {
				return fmt.Errorf("%w: a second authentication challenge", ErrProtocol)
			}
			authenticated = true
			if c.config.User == "" && c.config.Password == "" {
				return &Error{Code: 401, Message: "the server asks for a login, and none is configured"}
			}
			sasl := make([]byte, 0, 2+len(c.config.User)+len(c.config.Password))
			sasl = append(sasl, 0)
			sasl = append(sasl, c.config.User...)
			sasl = append(sasl, 0)
			sasl = append(sasl, c.config.Password...)
			err := c.send(id, "authentication", map[string]any{
				"sasl":          base64.StdEncoding.EncodeToString(sasl),
				"saslMechanism": "PLAIN",
			})
			clear(sasl)
			if err != nil {
				return err
			}
			continue
		case statusSuccess, statusPartialContent, statusNoContent:
		default:
			// The request is over, and the connection is still good.
			return &Error{Code: r.Status.Code, Message: trim(r.Status.Message), Exceptions: exceptions(r.Status.Attributes)}
		}
		if fnErr == nil && len(r.Result.Data) > 0 && r.Status.Code != statusNoContent {
			fnErr = c.deliver(r.Result.Data, fn)
			var pe interface{ protocol() }
			if errors.As(fnErr, &pe) {
				return fnErr
			}
		}
		if r.Status.Code != statusPartialContent {
			if fnErr != nil {
				return &callerError{fnErr}
			}
			return nil
		}
	}
}

// callerError carries fn's error through end without breaking the
// connection, which read the rest of the results.
type callerError struct{ err error }

func (e *callerError) Error() string { return e.err.Error() }
func (e *callerError) Unwrap() error { return e.err }

// decodeError is a reply's data that does not decode.
type decodeError struct{ err error }

func (e *decodeError) Error() string { return e.err.Error() }
func (e *decodeError) Unwrap() error { return e.err }
func (e *decodeError) protocol()     {}

func (c *Conn) deliver(data json.RawMessage, fn func(any) error) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return &decodeError{fmt.Errorf("%w: result data that is not JSON", ErrProtocol)}
	}
	var d decoder
	v, err := d.decode(raw)
	if err != nil {
		return &decodeError{err}
	}
	items, ok := v.([]any)
	if !ok {
		items = []any{v}
	}
	for _, item := range items {
		if t, ok := item.(Traverser); ok {
			if err := d.expand(t.Bulk); err != nil {
				return &decodeError{err}
			}
			for range t.Bulk {
				if err := fn(t.Value); err != nil {
					return err
				}
			}
			continue
		}
		if err := fn(item); err != nil {
			return err
		}
	}
	return nil
}
