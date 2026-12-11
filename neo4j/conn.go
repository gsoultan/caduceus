// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"time"

	"github.com/gsoultan/caduceus/internal/intern"
	"github.com/gsoultan/caduceus/internal/liveness"
	"github.com/gsoultan/caduceus/internal/sockio"
)

// Request and response message tags.
const (
	msgHello    = 0x01
	msgGoodbye  = 0x02
	msgReset    = 0x0F
	msgRun      = 0x10
	msgBegin    = 0x11
	msgCommit   = 0x12
	msgRollback = 0x13
	msgDiscard  = 0x2F
	msgPull     = 0x3F
	msgLogon    = 0x6A

	msgSuccess = 0x70
	msgRecord  = 0x71
	msgIgnored = 0x7E
	msgFailure = 0x7F
)

// maxChunk is the most a chunk carries.
const maxChunk = 0xFFFF

// MaxMessageSize bounds one message from the server, a record with all its
// values, so that a broken or hostile server cannot make the driver hold
// more.
const MaxMessageSize = 256 << 20

// Conn is one Bolt connection. It is not safe for concurrent use: run one
// query, or one transaction, at a time, or use a Pool.
type Conn struct {
	config  *Config
	netConn net.Conn
	br      *bufio.Reader

	major, minor byte
	utc          bool
	server       string
	connectionID string

	// p packs a message; out holds the chunks of those not yet sent.
	p   packer
	out []byte
	// msg is the message last read, reassembled from its chunks.
	msg    []byte
	header [2]byte
	// u reads c.msg.
	u unpacker
	// names are the map keys and labels the connection has read, kept so
	// that each is allocated once rather than once a record.
	names intern.Table

	w watcher

	// result is the result open on the connection, which must be read or
	// closed before anything else is sent.
	result *Result
	// tx is the transaction open on the connection.
	tx *Tx

	bookmark string
	closed   bool
	broken   error

	closeOnce sync.Once
}

// Connect parses connString with ParseConfig and opens a connection.
func Connect(ctx context.Context, connString string) (*Conn, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	return ConnectConfig(ctx, config)
}

// ConnectConfig opens a connection: dials, agrees on a Bolt version, and
// logs in.
func ConnectConfig(ctx context.Context, config *Config) (*Conn, error) {
	if config == nil || config.Address == "" {
		return nil, fmt.Errorf("%w: no address", ErrInvalidConnString)
	}
	config = config.Copy()
	timeout := config.ConnectTimeout
	if timeout == 0 {
		timeout = DefaultConnectTimeout
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	dial := config.DialFunc
	if dial == nil {
		dial = (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext
	}
	netConn, err := dial(ctx, "tcp", config.Address)
	if err != nil {
		return nil, &ConnError{Address: config.Address, Err: err}
	}
	if tcp, ok := netConn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	netConn = sockio.Wrap(netConn)
	if config.TLS != nil {
		tlsConn := tls.Client(netConn, config.TLS)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = netConn.Close()
			return nil, &ConnError{Address: config.Address, Err: err}
		}
		netConn = tlsConn
	}
	c := &Conn{config: config, netConn: netConn, br: bufio.NewReaderSize(netConn, 32<<10)}
	if err := c.w.start(ctx, netConn); err != nil {
		_ = netConn.Close()
		return nil, err
	}
	err = c.handshake()
	if err == nil {
		err = c.login()
	}
	// The socket's deadline is the context's and can pass a moment before
	// the context sees its own, so ask the watcher, which knows both.
	ctxErr := c.w.err()
	c.w.finish(netConn)
	if err != nil {
		_ = netConn.Close()
		var serverErr *Error
		if errors.As(err, &serverErr) || errors.Is(err, ErrNoVersion) {
			return nil, err
		}
		if ctxErr != nil {
			err = ctxErr
		}
		return nil, &ConnError{Address: config.Address, Err: err}
	}
	return c, nil
}

// handshake offers Bolt 5.4 down to 5.0, then 4.4.
func (c *Conn) handshake() error {
	hello := []byte{
		0x60, 0x60, 0xB0, 0x17,
		0, 4, 4, 5, // 5.4 and the four before it
		0, 0, 4, 4, // 4.4
		0, 0, 0, 0,
		0, 0, 0, 0,
	}
	if _, err := c.netConn.Write(hello); err != nil {
		return err
	}
	var v [4]byte
	if _, err := io.ReadFull(c.br, v[:]); err != nil {
		return err
	}
	c.major, c.minor = v[3], v[2]
	switch {
	case c.major == 5 && c.minor <= 4:
		c.utc = true
	case c.major == 4 && c.minor == 4:
	case c.major == 0 && c.minor == 0:
		return ErrNoVersion
	default:
		return fmt.Errorf("%w: the server chose %d.%d, which was not offered", ErrProtocol, c.major, c.minor)
	}
	return nil
}

func (c *Conn) atLeast(major, minor byte) bool {
	return c.major > major || c.major == major && c.minor >= minor
}

func (c *Conn) authToken(m map[string]any) {
	switch {
	case c.config.BearerToken != "":
		m["scheme"], m["credentials"] = "bearer", c.config.BearerToken
	case c.config.User != "":
		m["scheme"], m["principal"], m["credentials"] = "basic", c.config.User, c.config.Password
		if c.config.Realm != "" {
			m["realm"] = c.config.Realm
		}
	default:
		m["scheme"] = "none"
	}
}

func (c *Conn) login() error {
	extra := map[string]any{"user_agent": c.config.userAgent()}
	if c.config.Routing != nil {
		routing := make(map[string]any, len(c.config.Routing))
		for k, v := range c.config.Routing {
			routing[k] = v
		}
		extra["routing"] = routing
	}
	if c.atLeast(5, 3) {
		extra["bolt_agent"] = map[string]any{
			"product":          c.config.userAgent(),
			"platform":         runtime.GOOS + "; " + runtime.GOARCH,
			"language":         "Go/" + runtime.Version(),
			"language_details": "caduceus",
		}
	}
	if c.major == 4 {
		extra["patch_bolt"] = []any{"utc"}
	}
	logon := c.atLeast(5, 1)
	if !logon {
		c.authToken(extra)
	}
	if err := c.message(msgHello, 1, func(p *packer) error { return p.anyMap(extra) }); err != nil {
		return err
	}
	if logon {
		auth := map[string]any{}
		c.authToken(auth)
		if err := c.message(msgLogon, 1, func(p *packer) error { return p.anyMap(auth) }); err != nil {
			return err
		}
	}
	if err := c.flush(); err != nil {
		return err
	}
	meta, err := c.summary()
	if err != nil {
		return err
	}
	c.server, _ = meta["server"].(string)
	c.connectionID, _ = meta["connection_id"].(string)
	if patches, ok := meta["patch_bolt"].([]any); ok {
		for _, p := range patches {
			if p == "utc" {
				c.utc = true
			}
		}
	}
	if logon {
		if _, err := c.summary(); err != nil {
			return err
		}
	}
	return nil
}

// ServerAgent is what the server calls itself, such as Neo4j/5.26.0.
func (c *Conn) ServerAgent() string { return c.server }

// ProtocolVersion is the Bolt version agreed on, such as 5.4.
func (c *Conn) ProtocolVersion() (major, minor int) { return int(c.major), int(c.minor) }

// LastBookmark is the bookmark of the last transaction committed on the
// connection, auto-commit queries included. Passed in a later TxConfig, on
// any connection, it makes that transaction see this one's writes.
func (c *Conn) LastBookmark() string { return c.bookmark }

// message packs a message of n fields that fill writes, and chunks it into
// the output buffer. Nothing is sent until flush.
func (c *Conn) message(tag byte, n int, fill func(p *packer) error) error {
	c.p.utc = c.utc
	c.p.buf = c.p.buf[:0]
	c.p.structHeader(n, tag)
	if fill != nil {
		if err := fill(&c.p); err != nil {
			return err
		}
	}
	body := c.p.buf
	for len(body) > 0 {
		n := min(len(body), maxChunk)
		c.out = binary.BigEndian.AppendUint16(c.out, uint16(n))
		c.out = append(c.out, body[:n]...)
		body = body[n:]
	}
	c.out = append(c.out, 0, 0)
	return nil
}

// flush sends what message buffered.
func (c *Conn) flush() error {
	if len(c.out) == 0 {
		return nil
	}
	_, err := c.netConn.Write(c.out)
	c.out = c.out[:0]
	return err
}

// read reads one message into c.msg and returns its tag.
func (c *Conn) read() (byte, *unpacker, error) {
	c.msg = c.msg[:0]
	for {
		if _, err := io.ReadFull(c.br, c.header[:]); err != nil {
			return 0, nil, err
		}
		n := int(binary.BigEndian.Uint16(c.header[:]))
		if n == 0 {
			if len(c.msg) == 0 {
				continue // a NOOP, which keeps an idle connection alive
			}
			break
		}
		if len(c.msg)+n > MaxMessageSize {
			return 0, nil, fmt.Errorf("%w: a message of more than %d bytes", ErrProtocol, MaxMessageSize)
		}
		start := len(c.msg)
		c.msg = append(c.msg, make([]byte, n)...)[:start+n]
		if _, err := io.ReadFull(c.br, c.msg[start:]); err != nil {
			return 0, nil, err
		}
	}
	c.u = unpacker{buf: c.msg, names: &c.names}
	u := &c.u
	_, tag, err := u.structHeader()
	if err != nil {
		return 0, nil, err
	}
	return tag, u, nil
}

// summary reads one response that is not a record: a SUCCESS's metadata, a
// FAILURE's error, or for IGNORED, errIgnored.
func (c *Conn) summary() (map[string]any, error) {
	tag, u, err := c.read()
	if err != nil {
		return nil, err
	}
	return c.response(tag, u)
}

var errIgnored = errors.New("neo4j: the server ignored the request after an earlier failure")

func (c *Conn) response(tag byte, u *unpacker) (map[string]any, error) {
	switch tag {
	case msgSuccess, msgFailure:
		v, err := u.value(0)
		if err != nil {
			return nil, err
		}
		meta, ok := v.(map[string]any)
		if !ok && v != nil {
			return nil, fmt.Errorf("%w: a response's metadata is not a map", ErrProtocol)
		}
		if tag == msgFailure {
			return nil, failure(meta)
		}
		return meta, nil
	case msgIgnored:
		return nil, errIgnored
	case msgRecord:
		return nil, fmt.Errorf("%w: a record where none was asked for", ErrProtocol)
	}
	return nil, fmt.Errorf("%w: unknown message 0x%02X", ErrProtocol, tag)
}

func failure(meta map[string]any) *Error {
	e := &Error{}
	e.Code, _ = meta["code"].(string)
	if e.Code == "" {
		e.Code, _ = meta["neo4j_code"].(string)
	}
	e.Message, _ = meta["message"].(string)
	if e.Message == "" {
		e.Message, _ = meta["description"].(string)
	}
	e.GQLStatus, _ = meta["gql_status"].(string)
	return e
}

// recover brings the connection back to a ready state after a FAILURE: the
// responses still owed to requests already sent are read, IGNORED, and a
// RESET is sent and answered. owed is how many those are.
func (c *Conn) recover(owed int) error {
	for range owed {
		if _, err := c.summary(); err != nil && !errors.Is(err, errIgnored) {
			var serverErr *Error
			if !errors.As(err, &serverErr) {
				return err
			}
		}
	}
	if err := c.message(msgReset, 0, nil); err != nil {
		return err
	}
	if err := c.flush(); err != nil {
		return err
	}
	for {
		_, err := c.summary()
		if errors.Is(err, errIgnored) {
			continue
		}
		return err
	}
}

// begin starts an exchange watched by ctx, refusing a closed connection.
func (c *Conn) begin(ctx context.Context) error {
	if c.closed {
		if c.broken != nil {
			return c.broken
		}
		return ErrClosed
	}
	return c.w.start(ctx, c.netConn)
}

// end ends an exchange. A failed exchange whose error is not the server's
// leaves the connection mid-reply, so it is closed, and the context's error
// returned in place of the socket's if the context ended it.
func (c *Conn) end(err error) error {
	ctxErr := c.w.err()
	c.w.finish(c.netConn)
	if err == nil {
		return nil
	}
	var serverErr *Error
	if errors.As(err, &serverErr) || errors.Is(err, ErrUnsupportedValue) || errors.Is(err, ErrBusy) || errors.Is(err, ErrClosed) {
		return err
	}
	if ctxErr != nil {
		err = ctxErr
	}
	c.fail(err)
	return c.broken
}

// fail closes the connection after an error that left it unusable.
func (c *Conn) fail(err error) {
	if c.broken == nil {
		var connErr *ConnError
		if errors.As(err, &connErr) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			c.broken = err
		} else {
			c.broken = &ConnError{Address: c.config.Address, Err: err}
		}
	}
	c.closed = true
	c.closeOnce.Do(func() { _ = c.netConn.Close() })
}

// IsClosed reports whether the connection is closed, by Close or by an
// error that broke it.
func (c *Conn) IsClosed() bool { return c.closed }

// Close says goodbye to the server and closes the connection. An open
// result or transaction is abandoned; the server rolls the transaction
// back.
func (c *Conn) Close(ctx context.Context) error {
	if c.closed {
		return nil
	}
	c.closed = true
	if c.w.start(ctx, c.netConn) == nil {
		if c.message(msgGoodbye, 0, nil) == nil {
			_ = c.flush()
		}
		c.w.finish(c.netConn)
	}
	c.closeOnce.Do(func() { _ = c.netConn.Close() })
	return nil
}

// Ping makes a round trip, a RESET, which on an idle connection changes
// nothing.
func (c *Conn) Ping(ctx context.Context) error {
	if c.result != nil || c.tx != nil {
		return ErrBusy
	}
	if err := c.begin(ctx); err != nil {
		return err
	}
	err := c.message(msgReset, 0, nil)
	if err == nil {
		err = c.flush()
	}
	if err == nil {
		_, err = c.summary()
	}
	return c.end(err)
}

// CheckConn reports, without a round trip, whether an idle connection's
// server has hung up on it, closing the connection if so.
func (c *Conn) CheckConn() error {
	if c.closed {
		return ErrClosed
	}
	socket := c.netConn
	if t, ok := socket.(*tls.Conn); ok {
		socket = t.NetConn()
	}
	if c.br.Buffered() > 0 {
		c.fail(liveness.ErrUnasked)
		return c.broken
	}
	if err := liveness.Check(c.netConn, socket); err != nil {
		c.fail(err)
		return c.broken
	}
	return nil
}
