// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package hive

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gsoultan/caduceus/internal/liveness"
	"github.com/gsoultan/caduceus/internal/sockio"
	"github.com/gsoultan/caduceus/internal/thrift"
)

// transport carries one call and its reply.
type transport interface {
	// call sends a whole message and decodes the reply with read. A
	// failure that leaves the transport unusable is reported by broken.
	call(ctx context.Context, msg []byte, read func(*thrift.Reader) error) error
	broken() error
	check() error
	close() error
}

// SASL negotiation statuses.
const (
	saslStart    = 1
	saslOK       = 2
	saslBad      = 3
	saslError    = 4
	saslComplete = 5
)

// socketTransport is the binary transport: Thrift over TCP, framed by
// SASL, or bare for NOSASL.
type socketTransport struct {
	conn   net.Conn
	socket net.Conn
	raw    *bufio.Reader
	framed bool
	frames *frameReader
	in     *bufio.Reader
	reader *thrift.Reader
	w      watcher
	err    error
	out    []byte
}

// frameReader reads SASL frames' payloads as one stream.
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

func dialSocket(ctx context.Context, c *Config) (*socketTransport, error) {
	dial := c.DialContext
	if dial == nil {
		d := &net.Dialer{KeepAlive: 30 * time.Second}
		dial = d.DialContext
	}
	conn, err := dial(ctx, "tcp", c.Address)
	if err != nil {
		return nil, &ConnError{Op: "dial", Err: err}
	}
	conn = sockio.Wrap(conn)
	socket := conn
	if c.TLS != nil {
		tc := tls.Client(conn, c.TLS)
		if err := tc.HandshakeContext(ctx); err != nil {
			conn.Close()
			return nil, &ConnError{Op: "tls handshake", Err: err}
		}
		conn = tc
	}
	t := &socketTransport{conn: conn, socket: socket, framed: c.Auth != AuthNoSASL}
	var raw *bufio.Reader
	if t.framed {
		// Frame headers come through a small buffer; the payloads, read in
		// large pieces, pass it by on their way to the 64 KiB one.
		raw = bufio.NewReaderSize(conn, 4<<10)
		t.frames = &frameReader{r: raw, max: c.maxMessageSize()}
		t.in = bufio.NewReaderSize(t.frames, 64<<10)
	} else {
		raw = bufio.NewReaderSize(conn, 64<<10)
		t.in = raw
	}
	t.raw = raw
	t.reader = thrift.NewReader(t.in, c.maxMessageSize())
	if t.framed {
		if err := t.w.start(ctx, conn); err != nil {
			conn.Close()
			return nil, err
		}
		err := t.saslPlain(raw, c.user(), c.password())
		var werr error
		if err != nil {
			werr = t.w.err()
		}
		t.w.finish(conn)
		if err != nil {
			conn.Close()
			if werr != nil {
				return nil, werr
			}
			return nil, err
		}
	}
	return t, nil
}

func saslMessage(status byte, payload []byte) []byte {
	b := make([]byte, 5, 5+len(payload))
	b[0] = status
	binary.BigEndian.PutUint32(b[1:], uint32(len(payload)))
	return append(b, payload...)
}

// saslPlain logs in with SASL PLAIN, which takes one message each way.
func (t *socketTransport) saslPlain(r *bufio.Reader, user, password string) error {
	resp := make([]byte, 0, 2+len(user)+len(password))
	resp = append(resp, 0)
	resp = append(resp, user...)
	resp = append(resp, 0)
	resp = append(resp, password...)
	msg := saslMessage(saslStart, []byte("PLAIN"))
	msg = append(msg, saslMessage(saslComplete, resp)...)
	clear(resp)
	_, err := t.conn.Write(msg)
	clear(msg)
	if err != nil {
		return &ConnError{Op: "sasl", Err: err}
	}
	var h [5]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			err = fmt.Errorf("%w: the server hung up during login; is it set to NOSASL?", err)
		}
		return &ConnError{Op: "sasl", Err: err}
	}
	n := binary.BigEndian.Uint32(h[1:])
	if n > 64<<10 {
		return &ConnError{Op: "sasl", Err: errors.New("the server's reply is too long")}
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return &ConnError{Op: "sasl", Err: err}
	}
	switch h[0] {
	case saslComplete:
		return nil
	case saslBad, saslError:
		return &AuthError{Message: trim(strings.TrimSpace(string(payload)))}
	}
	if h[0] < saslStart || h[0] > saslComplete {
		// A server not speaking SASL, such as one set to NOSASL, answers
		// the first bytes some other way, or not at all.
		return &ConnError{Op: "sasl", Err: errors.New("the server does not speak SASL; is it set to NOSASL?")}
	}
	return &ConnError{Op: "sasl", Err: fmt.Errorf("unexpected status %d", h[0])}
}

func (t *socketTransport) call(ctx context.Context, msg []byte, read func(*thrift.Reader) error) error {
	if t.err != nil {
		return t.err
	}
	if err := t.w.start(ctx, t.conn); err != nil {
		return err
	}
	err := t.exchange(msg, read)
	var werr error
	if err != nil {
		werr = t.w.err()
	}
	t.w.finish(t.conn)
	if err != nil {
		var app *thrift.AppError
		if errors.As(err, &app) {
			return err
		}
		if werr != nil {
			err = werr
		} else if !errors.Is(err, thrift.ErrTooLarge) && !errors.Is(err, thrift.ErrProtocol) {
			err = &ConnError{Op: "call", Err: err}
		}
		t.err = fmt.Errorf("%w: %w", ErrClosed, err)
		t.conn.Close()
		return err
	}
	return nil
}

func (t *socketTransport) exchange(msg []byte, read func(*thrift.Reader) error) error {
	out := t.out[:0]
	if t.framed {
		out = binary.BigEndian.AppendUint32(out, uint32(len(msg)))
	}
	out = append(out, msg...)
	if cap(out) <= 1<<20 {
		t.out = out
	}
	if _, err := t.conn.Write(out); err != nil {
		return err
	}
	t.reader.Reset()
	if err := read(t.reader); err != nil {
		return err
	}
	if t.in.Buffered() > 0 || (t.framed && t.frames.left > 0) {
		return fmt.Errorf("%w: bytes after the reply", thrift.ErrProtocol)
	}
	return nil
}

func (t *socketTransport) broken() error { return t.err }

func (t *socketTransport) check() error {
	if t.err != nil {
		return t.err
	}
	if t.in.Buffered() > 0 || t.raw.Buffered() > 0 {
		return liveness.ErrUnasked
	}
	return liveness.Check(t.conn, t.socket)
}

func (t *socketTransport) close() error {
	if t.err == nil {
		t.err = ErrClosed
	}
	return t.conn.Close()
}

// httpTransport sends each call as an HTTP POST.
type httpTransport struct {
	client   *http.Client
	url      string
	user     string
	password string
	basic    bool
	max      int64
	// own is a transport made for this connection, not Config.Transport.
	own bool

	mu     sync.Mutex
	cookie string
	closed bool
}

func newHTTPTransport(c *Config) (*httpTransport, error) {
	u, err := c.endpoint()
	if err != nil {
		return nil, err
	}
	rt := c.Transport
	own := rt == nil
	if own {
		dial := c.DialContext
		if dial == nil {
			dial = (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext
		}
		rt = &http.Transport{
			Proxy:               http.ProxyFromEnvironment,
			DialContext:         dial,
			TLSClientConfig:     c.TLS,
			ForceAttemptHTTP2:   true,
			MaxIdleConnsPerHost: max(int(c.Limits.MaxConns), 4),
			IdleConnTimeout:     90 * time.Second,
		}
	}
	host := c.Address
	return &httpTransport{
		client: &http.Client{
			Transport: rt,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				// The password goes with every request: never to another host.
				if req.URL.Host != host {
					return fmt.Errorf("hive: refusing a redirect to another host")
				}
				if len(via) >= 5 {
					return errors.New("hive: too many redirects")
				}
				return nil
			},
		},
		url:      u,
		user:     c.user(),
		password: c.password(),
		basic:    c.Auth != AuthNoSASL,
		max:      c.maxMessageSize(),
		own:      own,
	}, nil
}

func (t *httpTransport) call(ctx context.Context, msg []byte, read func(*thrift.Reader) error) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(msg))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-thrift")
	req.Header.Set("Accept", "application/x-thrift")
	if t.basic {
		req.SetBasicAuth(t.user, t.password)
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return ErrClosed
	}
	if t.cookie != "" {
		req.Header.Set("Cookie", t.cookie)
	}
	t.mu.Unlock()
	resp, err := t.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &ConnError{Op: "call", Err: scrub(err)}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return &AuthError{Message: fmt.Sprintf("HTTP %d: %s", resp.StatusCode, trim(htmlTitle(string(body))))}
		}
		return &ConnError{Op: "call", Err: fmt.Errorf("HTTP %d: %s", resp.StatusCode, trim(htmlTitle(string(body))))}
	}
	for _, c := range resp.Cookies() {
		if c.Name == "hive.server2.auth" {
			t.mu.Lock()
			t.cookie = c.Name + "=" + c.Value
			t.mu.Unlock()
		}
	}
	body := bufio.NewReaderSize(io.LimitReader(resp.Body, t.max+1), 64<<10)
	if err := read(thrift.NewReader(body, t.max)); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}

// scrub drops the URL from a url.Error, which never holds the password
// here but may hold the path.
func scrub(err error) error {
	var ue interface{ Unwrap() error }
	if errors.As(err, &ue) {
		if inner := ue.Unwrap(); inner != nil {
			return inner
		}
	}
	return err
}

func htmlTitle(s string) string {
	s = strings.TrimSpace(s)
	if _, rest, ok := strings.Cut(s, "<title>"); ok {
		if title, _, ok := strings.Cut(rest, "</title>"); ok {
			return strings.TrimSpace(title)
		}
	}
	return s
}

func (t *httpTransport) broken() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ErrClosed
	}
	return nil
}

func (t *httpTransport) check() error { return t.broken() }

func (t *httpTransport) close() error {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	if t.own {
		// The transport is this connection's alone: its kept-alive
		// sockets would otherwise stay open until their idle timeout.
		t.client.CloseIdleConnections()
	}
	return nil
}
