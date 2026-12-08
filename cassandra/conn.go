// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/sockio"
)

// conn is one connection to a node. Requests are multiplexed over it by
// stream id: any number of goroutines may wait on it at once, and a request
// whose context ends is abandoned without disturbing the others.
type conn struct {
	addr    string
	netConn net.Conn
	config  *Config

	wmu sync.Mutex // serializes writes

	mu       sync.Mutex
	waiting  map[int16]chan frame // nil channel: abandoned
	err      error                // set once the connection failed
	prepared map[string]*prepareCall
	keyspace string

	streams  chan int16
	inFlight atomic.Int32
	done     chan struct{}
	onEvent  func(frame)

	// Set by dial, before the connection is shared, and only read after.
	compress bool      // requests go compressed
	shard    int       // the ScyllaDB shard the connection is served by, -1 if none
	sharding *sharding // how ScyllaDB splits the node into shards, nil if it does not
	lwtMask  int32     // the prepared metadata flag ScyllaDB marks a lightweight transaction with
	tablets  bool      // ScyllaDB tells where a tablet lives when a request misses
}

type prepareCall struct {
	done chan struct{}
	stmt *prepared
	err  error
}

// prepared is a prepared statement on a connection.
type prepared struct {
	id     []byte
	params metadata
	result metadata
	// keyspace and table are those of its markers, or else of its columns.
	keyspace, table string
	lwt             bool // ScyllaDB marked it a lightweight transaction
}

// dial connects to addr, says STARTUP, logs in, and sets the keyspace.
func dial(ctx context.Context, addr string, config *Config, keyspace string) (*conn, error) {
	return dialFrom(ctx, addr, addr, 0, config, keyspace)
}

// dialFrom connects to target from a local port, any if 0: a shard-aware
// port of addr, the node, picks the shard by it.
func dialFrom(ctx context.Context, addr, target string, localPort int, config *Config, keyspace string) (*conn, error) {
	if config.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, config.ConnectTimeout)
		defer cancel()
	}
	d := net.Dialer{KeepAlive: 30 * time.Second}
	if localPort != 0 {
		d.LocalAddr = &net.TCPAddr{Port: localPort}
	}
	nc, err := d.DialContext(ctx, "tcp", target)
	if err != nil {
		return nil, &connError{addr: addr, err: err}
	}
	nc = sockio.Wrap(nc)
	if config.TLS != nil {
		tc := config.TLS.Clone()
		if tc.ServerName == "" {
			if host, _, err := net.SplitHostPort(addr); err == nil {
				tc.ServerName = host
			}
		}
		tlsConn := tls.Client(nc, tc)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			nc.Close()
			return nil, &connError{addr: addr, err: err}
		}
		nc = tlsConn
	}
	streams := config.MaxRequestsPerConn
	if streams <= 0 || streams > 32768 {
		streams = 32768
	}
	c := &conn{
		addr:     addr,
		netConn:  nc,
		config:   config,
		waiting:  map[int16]chan frame{},
		prepared: map[string]*prepareCall{},
		streams:  make(chan int16, streams),
		done:     make(chan struct{}),
		shard:    -1,
	}
	for i := range streams {
		c.streams <- int16(i)
	}
	go c.readLoop()
	if err := c.startup(ctx); err != nil {
		c.close(err)
		return nil, err
	}
	if keyspace != "" {
		if err := c.use(ctx, keyspace); err != nil {
			c.close(err)
			return nil, err
		}
	}
	return c, nil
}

// startup asks what the node supports, then says STARTUP with the
// extensions of those the driver uses, and logs in.
func (c *conn) startup(ctx context.Context) error {
	f, err := c.roundTrip(ctx, opOptions, nil)
	if err != nil {
		return err
	}
	if f.opcode != opSupported {
		return fmt.Errorf("cassandra: unexpected opcode 0x%02x to OPTIONS", f.opcode)
	}
	r := reader{b: f.body}
	supported := r.stringMultimap()
	if r.err != nil {
		return r.err
	}
	options := map[string]string{"CQL_VERSION": "3.0.0", "DRIVER_NAME": "caduceus"}
	compress := false
	switch c.config.Compression {
	case "":
	case "lz4":
		if !slices.ContainsFunc(supported["COMPRESSION"], func(s string) bool { return strings.EqualFold(s, "lz4") }) {
			return fmt.Errorf("cassandra: %s does not support lz4 compression", c.addr)
		}
		options["COMPRESSION"] = "lz4"
		compress = true
	default:
		return fmt.Errorf("cassandra: unknown compression %q", c.config.Compression)
	}
	c.shard, c.sharding = parseSharding(supported)
	if v := first(supported["SCYLLA_LWT_ADD_METADATA_MARK"]); v != "" {
		if mask, ok := strings.CutPrefix(v, "LWT_OPTIMIZATION_META_BIT_MASK="); ok {
			if m, err := strconv.ParseUint(mask, 10, 32); err == nil && m != 0 {
				options["SCYLLA_LWT_ADD_METADATA_MARK"] = v
				c.lwtMask = int32(uint32(m))
			}
		}
	}
	if _, ok := supported["TABLETS_ROUTING_V1"]; ok && !c.config.DisableTokenAware {
		options["TABLETS_ROUTING_V1"] = ""
		c.tablets = true
	}
	var w writer
	w.stringMap(options)
	f, err = c.roundTrip(ctx, opStartup, w.b)
	if err != nil {
		return err
	}
	// Every frame after STARTUP goes compressed.
	c.compress = compress
	switch f.opcode {
	case opReady:
		return nil
	case opAuthenticate:
	default:
		return fmt.Errorf("cassandra: unexpected opcode 0x%02x to STARTUP", f.opcode)
	}
	authenticator := (&reader{b: f.body}).string()
	if c.config.Username == "" {
		return fmt.Errorf("cassandra: %s asks for a login (%s) and none is configured", c.addr, authenticator)
	}
	token := make([]byte, 0, 2+len(c.config.Username)+len(c.config.Password))
	token = append(token, 0)
	token = append(token, c.config.Username...)
	token = append(token, 0)
	token = append(token, c.config.Password...)
	for {
		w = writer{}
		w.bytes(token)
		f, err = c.roundTrip(ctx, opAuthResponse, w.b)
		if err != nil {
			return err
		}
		switch f.opcode {
		case opAuthSuccess:
			return nil
		case opAuthChallenge:
			// PasswordAuthenticator never challenges; a second answer of the
			// same token is what other authenticators taking PLAIN expect.
			continue
		default:
			return fmt.Errorf("cassandra: unexpected opcode 0x%02x to AUTH_RESPONSE", f.opcode)
		}
	}
}

// use sets the connection's keyspace.
func (c *conn) use(ctx context.Context, keyspace string) error {
	var w writer
	w.longString("USE " + quoteIdent(keyspace))
	w.short(uint16(One))
	w.byte(0)
	if _, err := c.roundTrip(ctx, opQuery, w.b); err != nil {
		return err
	}
	c.mu.Lock()
	c.keyspace = keyspace
	c.mu.Unlock()
	return nil
}

// roundTrip sends a request and waits for its response. A server error is
// returned as *Error, a failure of the connection as *connError.
func (c *conn) roundTrip(ctx context.Context, opcode byte, body []byte) (frame, error) {
	return c.roundTripFlags(ctx, 0, opcode, body)
}

// roundTripFlags sends a request with header flags, such as tracing.
func (c *conn) roundTripFlags(ctx context.Context, flags byte, opcode byte, body []byte) (frame, error) {
	var stream int16
	select {
	case stream = <-c.streams:
	case <-c.done:
		return frame{}, &connError{addr: c.addr, err: c.failure()}
	case <-ctx.Done():
		return frame{}, ctx.Err()
	}
	ch := make(chan frame, 1)
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		c.streams <- stream
		return frame{}, &connError{addr: c.addr, err: c.err}
	}
	c.waiting[stream] = ch
	c.mu.Unlock()
	c.inFlight.Add(1)
	defer c.inFlight.Add(-1)

	if err := c.write(ctx, flags, stream, opcode, body); err != nil {
		var notWritten errNotWritten
		if errors.As(err, &notWritten) {
			// The context ended before the request went out: the
			// connection, which other requests share, is untouched.
			c.mu.Lock()
			_, ok := c.waiting[stream]
			delete(c.waiting, stream)
			c.mu.Unlock()
			if ok {
				c.streams <- stream
			}
			return frame{}, notWritten.err
		}
		c.close(err)
		return frame{}, &connError{addr: c.addr, err: err}
	}
	select {
	case f, ok := <-ch:
		if !ok {
			return frame{}, &connError{addr: c.addr, err: c.failure(), written: true}
		}
		if f.opcode == opError {
			return f, parseError(f.body)
		}
		return f, nil
	case <-ctx.Done():
		c.mu.Lock()
		if _, ok := c.waiting[stream]; ok {
			// The reader frees the stream when its response arrives.
			c.waiting[stream] = nil
		}
		c.mu.Unlock()
		return frame{}, ctx.Err()
	}
}

func (c *conn) write(ctx context.Context, flags byte, stream int16, opcode byte, body []byte) error {
	if len(body) > maxFrameBody {
		return errors.New("request too large")
	}
	var buf []byte
	if c.compress && len(body) > 0 {
		buf = make([]byte, headerSize, headerSize+4+lz4Bound(len(body)))
		buf = compressBody(buf, body)
		n := len(buf) - headerSize
		buf = appendHeader(buf[:0], flags|flagCompression, stream, opcode, n)[:headerSize+n]
	} else {
		buf = make([]byte, 0, headerSize+len(body))
		buf = appendHeader(buf, flags, stream, opcode, len(body))
		buf = append(buf, body...)
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if err := ctx.Err(); err != nil {
		return errNotWritten{err}
	}
	d, hasDeadline := ctx.Deadline()
	if hasDeadline {
		_ = c.netConn.SetWriteDeadline(d)
	}
	var (
		stop        func() bool
		interrupted chan struct{}
	)
	if ctx.Done() != nil {
		// A node that stops reading fills the socket's buffer, and a write
		// then blocks, holding every other request's writes behind it, until
		// the deadline: a context without one has to end it by itself. A
		// write cut short leaves part of a frame sent, and the caller closes
		// the connection on its error.
		interrupted = make(chan struct{})
		nc := c.netConn
		stop = context.AfterFunc(ctx, func() {
			defer close(interrupted)
			_ = nc.SetWriteDeadline(time.Unix(1, 0))
		})
	}
	n, err := c.netConn.Write(buf)
	fired := stop != nil && !stop()
	if fired {
		<-interrupted
	}
	if hasDeadline || fired {
		_ = c.netConn.SetWriteDeadline(time.Time{})
	}
	if err != nil && ctx.Err() != nil {
		err = fmt.Errorf("%w (%w)", ctx.Err(), err)
		if n == 0 {
			return errNotWritten{err}
		}
	}
	return err
}

// errNotWritten is a write's error when nothing of the frame was written,
// which leaves the connection as good as it was.
type errNotWritten struct{ err error }

func (e errNotWritten) Error() string { return e.err.Error() }
func (e errNotWritten) Unwrap() error { return e.err }

// readLoop reads responses and hands each to the request waiting on its
// stream; an event goes to onEvent.
func (c *conn) readLoop() {
	br := bufio.NewReaderSize(c.netConn, 64<<10)
	var header [headerSize]byte
	for {
		if _, err := io.ReadFull(br, header[:]); err != nil {
			c.close(err)
			return
		}
		n := binary.BigEndian.Uint32(header[5:])
		if n > maxFrameBody {
			c.close(errMalformed)
			return
		}
		body := make([]byte, n)
		if _, err := io.ReadFull(br, body); err != nil {
			c.close(err)
			return
		}
		f, err := parseFrame(header, body)
		if err != nil {
			c.close(err)
			return
		}
		if f.stream < 0 {
			if f.opcode == opEvent && c.onEvent != nil {
				c.onEvent(f)
			}
			continue
		}
		c.mu.Lock()
		ch, ok := c.waiting[f.stream]
		delete(c.waiting, f.stream)
		c.mu.Unlock()
		if !ok {
			continue
		}
		if ch != nil {
			ch <- f
		}
		c.streams <- f.stream
	}
}

// close fails the connection: every waiting request gets the error.
func (c *conn) close(err error) {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return
	}
	if err == nil {
		err = ErrClosed
	}
	c.err = err
	waiting := c.waiting
	c.waiting = map[int16]chan frame{}
	c.mu.Unlock()
	_ = c.netConn.Close()
	close(c.done)
	for _, ch := range waiting {
		if ch != nil {
			close(ch)
		}
	}
}

func (c *conn) currentKeyspace() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.keyspace
}

func (c *conn) failure() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *conn) closed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// prepare prepares cql on the connection once; concurrent callers share
// the one PREPARE.
func (c *conn) prepare(ctx context.Context, cql string) (*prepared, error) {
	c.mu.Lock()
	key := c.keyspace + "\x00" + cql
	if call, ok := c.prepared[key]; ok {
		c.mu.Unlock()
		select {
		case <-call.done:
			if call.err == nil {
				return call.stmt, nil
			}
			return nil, call.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &prepareCall{done: make(chan struct{})}
	c.prepared[key] = call
	c.mu.Unlock()

	var w writer
	w.longString(cql)
	f, err := c.roundTrip(ctx, opPrepare, w.b)
	if err == nil {
		call.stmt, err = parsePrepared(f)
	}
	if err == nil && c.lwtMask != 0 {
		call.stmt.lwt = call.stmt.params.flags&c.lwtMask != 0
	}
	call.err = err
	close(call.done)
	if err != nil {
		c.mu.Lock()
		delete(c.prepared, key)
		c.mu.Unlock()
		return nil, err
	}
	return call.stmt, nil
}

// forget drops a statement the server no longer has prepared.
func (c *conn) forget(cql string) {
	c.mu.Lock()
	delete(c.prepared, c.keyspace+"\x00"+cql)
	c.mu.Unlock()
}

func parsePrepared(f frame) (*prepared, error) {
	r := reader{b: f.body}
	if f.opcode != opResult || r.int() != resultPrepared {
		return nil, errMalformed
	}
	p := &prepared{id: append([]byte(nil), r.shortBytes()...)}
	p.params = r.readMetadata(true)
	p.result = r.readMetadata(false)
	if r.err != nil {
		return nil, r.err
	}
	for _, cols := range [][]Column{p.params.columns, p.result.columns} {
		if len(cols) > 0 && p.keyspace == "" {
			p.keyspace, p.table = cols[0].Keyspace, cols[0].Table
		}
	}
	return p, nil
}

// Result kinds.
const (
	resultVoid         = 0x0001
	resultRows         = 0x0002
	resultSetKeyspace  = 0x0003
	resultPrepared     = 0x0004
	resultSchemaChange = 0x0005
)

// quoteIdent double-quotes a CQL identifier.
func quoteIdent(s string) string {
	b := make([]byte, 0, len(s)+2)
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		if s[i] == '"' {
			b = append(b, '"')
		}
		b = append(b, s[i])
	}
	return string(append(b, '"'))
}
