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
}

// dial connects to addr, says STARTUP, logs in, and sets the keyspace.
func dial(ctx context.Context, addr string, config *Config, keyspace string) (*conn, error) {
	if config.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, config.ConnectTimeout)
		defer cancel()
	}
	d := net.Dialer{KeepAlive: 30 * time.Second}
	nc, err := d.DialContext(ctx, "tcp", addr)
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

func (c *conn) startup(ctx context.Context) error {
	var w writer
	w.stringMap(map[string]string{"CQL_VERSION": "3.0.0", "DRIVER_NAME": "caduceus"})
	f, err := c.roundTrip(ctx, opStartup, w.b)
	if err != nil {
		return err
	}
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

	if err := c.write(ctx, stream, opcode, body); err != nil {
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

func (c *conn) write(ctx context.Context, stream int16, opcode byte, body []byte) error {
	if len(body) > maxFrameBody {
		return errors.New("request too large")
	}
	buf := make([]byte, 0, headerSize+len(body))
	buf = appendHeader(buf, stream, opcode, len(body))
	buf = append(buf, body...)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if d, ok := ctx.Deadline(); ok {
		_ = c.netConn.SetWriteDeadline(d)
		defer c.netConn.SetWriteDeadline(time.Time{})
	}
	_, err := c.netConn.Write(buf)
	return err
}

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
