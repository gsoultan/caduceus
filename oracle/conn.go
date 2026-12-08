// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/sockio"
)

// Conn is one session with an Oracle database. It is not safe for
// concurrent use; calls on it are serialized.
type Conn struct {
	config     *Config
	nc         net.Conn
	t          *transport
	nego       *negotiation
	descriptor string
	session    map[string]string // the logon's session properties
	sid        int
	serial     int
	txID       []byte
	last       *summary
	version    string

	mu       sync.Mutex
	closed   atomic.Bool
	bad      error
	inTx     bool
	cursors  []int // cursors to close with the next call
	prefetch int

	// interruptMu orders a cancellation's interruption of the socket against
	// the end of the call it was for, so that one that loses the race cannot
	// set its deadline after call cleared it, failing the next call on a good
	// connection.
	interruptMu  sync.Mutex
	interrupting bool
}

func osHostname() (string, error) { return os.Hostname() }

func osUser() string {
	if u := os.Getenv("USER"); u != "" {
		return u
	}
	return os.Getenv("USERNAME")
}

// Connect opens a connection from a URL; see ParseConfig.
func Connect(ctx context.Context, connString string) (*Conn, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	return ConnectConfig(ctx, config)
}

// ConnectConfig opens a connection.
func ConnectConfig(ctx context.Context, config *Config) (*Conn, error) {
	if config.Host == "" {
		return nil, errors.New("oracle: no host")
	}
	if config.Service == "" && config.SID == "" {
		return nil, errors.New("oracle: no service name or SID")
	}
	timeout := config.DialTimeout
	if timeout == 0 {
		timeout = 15 * time.Second
	}
	if _, ok := ctx.Deadline(); !ok && timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	c := &Conn{config: config.Copy(), prefetch: config.PrefetchRows}
	if c.prefetch <= 0 {
		c.prefetch = 256
	}
	host, port := config.Host, config.Port
	if port == 0 {
		port = 1521
	}
	program := config.Program
	if program == "" {
		program = "caduceus"
	}
	for redirects := 0; ; redirects++ {
		if redirects > 5 {
			return nil, errors.New("oracle: too many redirects")
		}
		var d net.Dialer
		nc, err := d.DialContext(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			return nil, err
		}
		nc = sockio.Wrap(nc)
		if config.TLS != nil {
			tc := tls.Client(nc, c.config.TLS)
			if err := tc.HandshakeContext(ctx); err != nil {
				nc.Close()
				return nil, err
			}
			nc = tc
		}
		if dl, ok := ctx.Deadline(); ok {
			nc.SetDeadline(dl)
		}
		c.nc = nc
		c.t = newTransport(nc)
		c.descriptor = c.config.descriptor(host, port, program)
		redirect, err := c.t.connect(c.descriptor)
		if err != nil {
			nc.Close()
			return nil, err
		}
		if redirect == "" {
			break
		}
		nc.Close()
		h, p := parseAddress(redirect)
		if h == "" {
			return nil, errors.New("oracle: the listener redirected to an address that does not parse")
		}
		host, port = h, p
	}
	if err := c.startup(ctx); err != nil {
		c.nc.Close()
		return nil, err
	}
	c.nc.SetDeadline(time.Time{})
	return c, nil
}

// parseAddress reads HOST and PORT from an address description.
func parseAddress(s string) (string, int) {
	get := func(key string) string {
		up := strings.ToUpper(s)
		i := strings.Index(up, "("+key)
		if i < 0 {
			return ""
		}
		rest := s[i+1+len(key):]
		j := strings.IndexByte(rest, '=')
		k := strings.IndexByte(rest, ')')
		if j < 0 || k < j {
			return ""
		}
		return strings.TrimSpace(rest[j+1 : k])
	}
	port, _ := strconv.Atoi(get("PORT"))
	if port == 0 {
		port = 1521
	}
	return get("HOST"), port
}

// startup runs the negotiations and the logon.
func (c *Conn) startup(ctx context.Context) error {
	t := c.t
	if t.acfl0&1 != 0 && t.acfl0&4 == 0 && t.acfl1&8 == 0 {
		if err := t.ano(); err != nil {
			return err
		}
	}
	n, err := t.protocol()
	if err != nil {
		return err
	}
	c.nego = n
	if err := t.dataTypes(n); err != nil {
		return err
	}
	var mode uint32
	switch c.config.Role {
	case RoleSysDBA:
		mode = modeSysDBA
	case RoleSysOper:
		mode = modeSysOper
	}
	if err := c.authenticate(c.config.User, c.config.Password, mode); err != nil {
		return err
	}
	if c.bad != nil {
		return c.bad
	}
	return nil
}

// broken marks the connection unusable after a protocol or I/O error.
func (c *Conn) broken(err error) error {
	if c.bad == nil {
		c.bad = err
		c.closed.Store(true)
		if c.nc != nil {
			c.nc.Close()
		}
	}
	return err
}

// call runs one round trip under the lock, with the context's deadline and
// cancellation on the socket.
func (c *Conn) call(ctx context.Context, f func() error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bad != nil {
		return c.bad
	}
	if c.closed.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	dl, hasDeadline := ctx.Deadline()
	if hasDeadline {
		c.nc.SetDeadline(dl)
	}
	if ctx.Done() == nil {
		err := f()
		if hasDeadline {
			c.nc.SetDeadline(time.Time{})
		}
		return err
	}
	c.interrupting = true
	stop := context.AfterFunc(ctx, func() {
		// Wake the blocked read; the connection is then unusable.
		c.interruptMu.Lock()
		defer c.interruptMu.Unlock()
		if c.interrupting {
			c.nc.SetDeadline(time.Unix(1, 0))
		}
	})
	err := f()
	fired := !stop()
	c.interruptMu.Lock()
	c.interrupting = false
	c.interruptMu.Unlock()
	if fired && err != nil {
		if c.bad == nil {
			c.broken(ctx.Err())
		}
		return ctx.Err()
	}
	if (hasDeadline || fired) && c.bad == nil {
		// A cancellation that came as the call ended may have set its
		// deadline: the call itself went through, so the connection is
		// good, and the next call must not find that deadline.
		c.nc.SetDeadline(time.Time{})
	}
	return err
}

// ErrClosed is returned by calls on a closed connection.
var ErrClosed = errors.New("oracle: connection closed")

// IsClosed reports whether the connection is closed or broken.
func (c *Conn) IsClosed() bool { return c.closed.Load() }

// Config returns the configuration the connection was opened with.
func (c *Conn) Config() *Config { return c.config }

// SessionID returns the server's session id and serial number.
func (c *Conn) SessionID() (sid, serial int) {
	if c.sid == 0 {
		if v, err := strconv.Atoi(c.session["AUTH_SESSION_ID"]); err == nil {
			c.sid = v
		}
		if v, err := strconv.Atoi(c.session["AUTH_SERIAL_NUM"]); err == nil {
			c.serial = v
		}
	}
	return c.sid, c.serial
}

// ServerVersion returns the server's version, such as "23.0.0.0.0".
func (c *Conn) ServerVersion() string {
	if c.version != "" {
		return c.version
	}
	if v, err := strconv.ParseUint(c.session["AUTH_VERSION_NO"], 10, 32); err == nil {
		parts := []uint64{v >> 24 & 0xff, v >> 20 & 0xf, v >> 12 & 0xff, v >> 8 & 0xf, v & 0xff}
		if parts[0] >= 18 {
			parts = []uint64{v >> 24 & 0xff, v >> 16 & 0xff, v >> 12 & 0xf, v >> 4 & 0xff, v & 0xf}
		}
		s := make([]string, len(parts))
		for i, p := range parts {
			s[i] = strconv.FormatUint(p, 10)
		}
		c.version = strings.Join(s, ".")
	}
	return c.version
}

// simple sends a one-byte function call with no arguments and reads its
// reply: commit, rollback, ping, logoff.
func (c *Conn) simple(fn byte) error {
	t := c.t
	t.begin()
	c.piggybackClose()
	t.putBytes(3, fn, 0)
	if err := t.send(); err != nil {
		return c.broken(err)
	}
	return c.readReply(nil)
}

// piggybackClose prefixes the request with a call that closes the cursors
// waiting to be closed.
func (c *Conn) piggybackClose() {
	if len(c.cursors) == 0 {
		return
	}
	t := c.t
	t.putBytes(0x11, 0x69, 0, 1)
	t.putUB(uint64(len(c.cursors)))
	for _, id := range c.cursors {
		t.putUB(uint64(id))
	}
	c.cursors = c.cursors[:0]
}

// Ping makes a round trip to the server.
func (c *Conn) Ping(ctx context.Context) error {
	return c.call(ctx, func() error { return c.simple(0x93) })
}

// Commit commits the current transaction. Statements run outside a
// transaction (Begin) commit on their own.
func (c *Conn) commit(ctx context.Context) error {
	return c.call(ctx, func() error { return c.simple(0x0e) })
}

func (c *Conn) rollback(ctx context.Context) error {
	return c.call(ctx, func() error { return c.simple(0x0f) })
}

// Close logs off and closes the connection.
func (c *Conn) Close(ctx context.Context) error {
	if c.closed.Swap(true) {
		return nil
	}
	if !c.mu.TryLock() {
		// A call is under way, perhaps blocked on a server that does not
		// answer: closing the socket ends it, where waiting for the lock
		// could wait forever.
		return c.nc.Close()
	}
	defer c.mu.Unlock()
	if c.bad == nil {
		c.nc.SetDeadline(time.Now().Add(5 * time.Second))
		_ = c.simple(0x09)
	}
	return c.nc.Close()
}
