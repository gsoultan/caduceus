// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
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
var ErrInvalidConnString = errors.New("redis: invalid connection string")

// ErrClosed is a connection or client used after Close, or a connection
// that a failure closed.
var ErrClosed = errors.New("redis: closed")

// Config is how to reach Redis.
type Config struct {
	// Address is host:port, or a Unix socket path when Network is unix.
	Address string
	Network string
	// User and Password log in; an empty User with a Password is the
	// default user, as AUTH password has it.
	User     string
	Password string
	// DB is the database SELECT picks.
	DB int
	// Protocol is 3 for RESP3, the default, or 2.
	Protocol int
	// ClientName names the connection, for CLIENT LIST.
	ClientName string
	// TLS, if set, connects over TLS.
	TLS *tls.Config
	// ConnectTimeout bounds a connection's dial and login, if the context
	// has no earlier deadline; zero means ten seconds.
	ConnectTimeout time.Duration
	// DialContext, if set, opens the connection.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)
	// Multiplex is how many connections the client shares among the
	// commands of every goroutine, written together and answered in order;
	// see Client. Zero means 2, and a negative number shares none: every
	// command then takes a connection of its own from the pool.
	Multiplex int
	// CacheSize, if positive, turns on client-side caching of the values
	// Client.GetCached reads, keeping this many bytes of them at most: a
	// value read again comes from the client's memory, with no round trip,
	// until the server says it changed. It needs RESP3 and shared
	// connections; without them GetCached is Get.
	CacheSize int
	// CacheTTL bounds how long a cached value is served, besides its key's
	// own time to live; zero means a minute.
	CacheTTL time.Duration
	// Limits are the pool's, which serves commands that cannot share a
	// connection, WithConn, and every command when Multiplex is negative.
	Limits connpool.Limits
}

// ParseConfig parses a connection string:
//
//	redis://user:password@host:6379/0?protocol=3&client_name=app
//
// rediss:// is TLS, and unix:///path/to/redis.sock?db=0 a Unix socket. The
// options are db, protocol, multiplex, client_name, connect_timeout, tls
// (insecure to skip checking the certificate), cache_size (bytes) and
// cache_ttl, and the pool_* options.
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as redis://", ErrInvalidConnString)
	}
	c := &Config{Network: "tcp", Protocol: 3}
	switch strings.ToLower(scheme) {
	case "redis":
	case "rediss":
		c.TLS = &tls.Config{}
	case "unix":
		c.Network = "unix"
	default:
		return nil, fmt.Errorf("%w: unknown scheme", ErrInvalidConnString)
	}
	rest, query, _ := strings.Cut(rest, "?")
	var authority, path, host string
	if c.Network == "unix" {
		if at := strings.LastIndexByte(rest, '@'); at >= 0 {
			authority, path = rest[:at+1], rest[at+1:]
		} else {
			path = rest
		}
	} else {
		authority, path, _ = strings.Cut(rest, "/")
	}
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		user, pass, hasPass := strings.Cut(authority[:at], ":")
		var err error
		if c.User, err = url.PathUnescape(user); err != nil {
			return nil, fmt.Errorf("%w: the user is not escaped properly", ErrInvalidConnString)
		}
		if c.Password, err = url.PathUnescape(pass); err != nil {
			return nil, fmt.Errorf("%w: the password is not escaped properly", ErrInvalidConnString)
		}
		if !hasPass {
			// redis://password@host is how many write the default user's
			// password.
			c.User, c.Password = "", c.User
		}
		authority = authority[at+1:]
	}
	if c.Network == "unix" {
		if path == "" || path[0] != '/' {
			return nil, fmt.Errorf("%w: a Unix socket needs an absolute path", ErrInvalidConnString)
		}
		c.Address = path
	} else {
		if authority == "" || strings.ContainsAny(authority, ", ") {
			return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
		}
		h, port, err := net.SplitHostPort(authority)
		if err != nil {
			h, port = strings.Trim(authority, "[]"), "6379"
		}
		host = h
		if n, err := strconv.Atoi(port); err != nil || n <= 0 || n > 65535 || host == "" {
			return nil, fmt.Errorf("%w: invalid host or port", ErrInvalidConnString)
		}
		c.Address = net.JoinHostPort(host, port)
		if path = strings.Trim(path, "/"); path != "" {
			db, err := strconv.Atoi(path)
			if err != nil || db < 0 {
				return nil, fmt.Errorf("%w: the path is the database number", ErrInvalidConnString)
			}
			c.DB = db
		}
		if c.TLS != nil {
			c.TLS.ServerName = host
		}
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
		case "db":
			db, err := strconv.Atoi(v)
			if err != nil || db < 0 {
				return nil, fmt.Errorf("%w: invalid db", ErrInvalidConnString)
			}
			c.DB = db
		case "multiplex":
			n, err := strconv.Atoi(v)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid multiplex", ErrInvalidConnString)
			}
			c.Multiplex = n
		case "protocol":
			switch v {
			case "2":
				c.Protocol = 2
			case "3":
				c.Protocol = 3
			default:
				return nil, fmt.Errorf("%w: protocol is 2 or 3", ErrInvalidConnString)
			}
		case "client_name":
			if strings.ContainsAny(v, " \r\n") {
				return nil, fmt.Errorf("%w: a client name has no spaces", ErrInvalidConnString)
			}
			c.ClientName = v
		case "cache_size":
			n, err := strconv.Atoi(v)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("%w: invalid cache_size", ErrInvalidConnString)
			}
			c.CacheSize = n
		case "cache_ttl":
			d, err := time.ParseDuration(v)
			if err != nil || d < 0 {
				return nil, fmt.Errorf("%w: invalid cache_ttl", ErrInvalidConnString)
			}
			c.CacheTTL = d
		case "connect_timeout", "dial_timeout":
			d, err := time.ParseDuration(v)
			if err != nil {
				n, err2 := strconv.Atoi(v)
				if err2 != nil {
					return nil, fmt.Errorf("%w: invalid connect_timeout", ErrInvalidConnString)
				}
				d = time.Duration(n) * time.Second
			}
			if d < 0 {
				return nil, fmt.Errorf("%w: invalid connect_timeout", ErrInvalidConnString)
			}
			c.ConnectTimeout = d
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
	return c, nil
}

// Conn is one connection. It is not safe for concurrent use; Client is.
type Conn struct {
	config   *Config
	netConn  net.Conn
	r        reader
	wbuf     cmdBuf
	w        watcher
	protocol int
	broken   error
	// Version is the server's version, from HELLO, when it says.
	Version string
}

// ConnError is a connection that failed: it could not be opened, or broke
// during a command, and is closed.
type ConnError struct{ Err error }

func (e *ConnError) Error() string { return "redis: " + e.Err.Error() }

func (e *ConnError) Unwrap() error { return e.Err }

// Connect opens a connection and logs in.
func Connect(ctx context.Context, config *Config) (*Conn, error) {
	timeout := config.ConnectTimeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	if _, ok := ctx.Deadline(); !ok && timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	network := config.Network
	if network == "" {
		network = "tcp"
	}
	dial := config.DialContext
	if dial == nil {
		dial = (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext
	}
	netConn, err := dial(ctx, network, config.Address)
	if err != nil {
		if ctxErr := ctxDone(ctx); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, &ConnError{Err: err}
	}
	netConn = sockio.Wrap(netConn)
	if config.TLS != nil {
		tlsConn := tls.Client(netConn, config.TLS)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			netConn.Close()
			if ctxErr := ctxDone(ctx); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, &ConnError{Err: err}
		}
		netConn = tlsConn
	}
	c := &Conn{config: config, netConn: netConn, r: reader{r: bufio.NewReaderSize(netConn, maxLine)}, protocol: 2}
	if err := c.login(ctx); err != nil {
		c.netConn.Close()
		return nil, err
	}
	return c, nil
}

// ctxDone is ctx's error, or DeadlineExceeded if its deadline has passed:
// a socket's deadline, which is the context's, can pass a moment before the
// context sees its own.
func ctxDone(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
		return context.DeadlineExceeded
	}
	return nil
}

func (c *Conn) login(ctx context.Context) error {
	cfg := c.config
	want := cfg.Protocol
	if want == 0 {
		want = 3
	}
	if want == 3 {
		args := []any{"HELLO", 3}
		if cfg.Password != "" {
			user := cfg.User
			if user == "" {
				user = "default"
			}
			args = append(args, "AUTH", user, cfg.Password)
		}
		if cfg.ClientName != "" {
			args = append(args, "SETNAME", cfg.ClientName)
		}
		reply, err := c.Do(ctx, args...)
		var e *Error
		switch {
		case err == nil:
			c.protocol = 3
			if m, ok := reply.(Map); ok {
				c.Version, _ = m["version"].(string)
			}
		case errors.As(err, &e) && strings.Contains(strings.ToLower(e.Message), "unknown command"):
			// Redis before 6 has no HELLO: log in the old way.
			want = 2
		default:
			return err
		}
	}
	if want == 2 {
		if cfg.Password != "" {
			args := []any{"AUTH", cfg.Password}
			if cfg.User != "" {
				args = []any{"AUTH", cfg.User, cfg.Password}
			}
			if _, err := c.Do(ctx, args...); err != nil {
				return err
			}
		}
		if cfg.ClientName != "" {
			if _, err := c.Do(ctx, "CLIENT", "SETNAME", cfg.ClientName); err != nil {
				return err
			}
		}
	}
	if cfg.DB != 0 {
		if _, err := c.Do(ctx, "SELECT", cfg.DB); err != nil {
			return err
		}
	}
	return nil
}

// Protocol is 3 if the connection speaks RESP3, 2 if RESP2.
func (c *Conn) Protocol() int { return c.protocol }

// Close closes the connection.
func (c *Conn) Close(ctx context.Context) error {
	if c.broken == nil {
		c.broken = ErrClosed
	}
	return c.netConn.Close()
}

// fail closes a connection a failure left mid-reply.
func (c *Conn) fail(err error) error {
	if c.broken == nil {
		c.broken = err
	}
	c.netConn.Close()
	if ctxErr := c.w.err(); ctxErr != nil {
		return ctxErr
	}
	var e *ConnError
	if errors.As(err, &e) || errors.Is(err, ErrProtocol) {
		return err
	}
	return &ConnError{Err: err}
}

// Do sends a command and returns its reply: a string for a simple or bulk
// string, int64, float64, bool, nil, *big.Int, []any for an array or a
// set, Map, or Verbatim. An error reply is returned as an *Error.
func (c *Conn) Do(ctx context.Context, args ...any) (any, error) {
	if len(args) == 0 {
		return nil, errors.New("redis: an empty command")
	}
	_, rep, err := c.roundTrip(ctx, 1, func(w *cmdBuf) error { return w.command(args) }, nil)
	if err != nil {
		return nil, err
	}
	if e, ok := rep.v.(*Error); ok {
		return nil, e
	}
	return rep.v, nil
}

// Pipeline sends commands in one write and reads their replies in order.
// A command's error reply is its *Error in the replies; the error returned
// is the connection's, which closes it.
func (c *Conn) Pipeline(ctx context.Context, cmds [][]any) ([]any, error) {
	if len(cmds) == 0 {
		return nil, nil
	}
	replies, rep, err := c.roundTrip(ctx, len(cmds), func(w *cmdBuf) error { return w.commands(cmds) }, nil)
	if err == nil && len(cmds) == 1 {
		replies = []any{rep.v}
	}
	return replies, err
}

// roundTrip writes what encode appends and reads want replies, with parse,
// or reader.reply if parse is nil. One reply comes back alone, as rep;
// more than one in replies, untyped.
func (c *Conn) roundTrip(ctx context.Context, want int, encode func(*cmdBuf) error, parse parser) (replies []any, rep reply, err error) {
	if c.broken != nil {
		return nil, rep, ErrClosed
	}
	c.wbuf.reset()
	if err := encode(&c.wbuf); err != nil {
		c.wbuf.reset()
		return nil, rep, err
	}
	if err := c.w.start(ctx, c.netConn); err != nil {
		c.wbuf.reset()
		return nil, rep, err
	}
	defer c.w.finish(c.netConn)
	err = c.wbuf.writeTo(c.netConn)
	c.wbuf.reset()
	if err != nil {
		return nil, rep, c.fail(err)
	}
	if parse == nil || want > 1 {
		parse = parseAny
	}
	if want > 1 {
		replies = make([]any, 0, want)
	}
	for got := 0; got < want; {
		if b, err := c.r.r.Peek(1); err == nil && b[0] == '>' {
			// Out-of-band, such as a tracking invalidation: not a reply.
			if _, err := c.r.reply(); err != nil {
				return nil, rep, c.fail(err)
			}
			continue
		}
		rep, err = parse(&c.r)
		if err != nil {
			return nil, rep, c.fail(err)
		}
		if want > 1 {
			replies = append(replies, rep.v)
		}
		got++
	}
	return replies, rep, nil
}

// Ping checks the connection with a round trip.
func (c *Conn) Ping(ctx context.Context) error {
	_, err := c.Do(ctx, "PING")
	return err
}

// check tells whether an idle connection is still sound, without a round
// trip.
func (c *Conn) check() error {
	if c.broken != nil {
		return c.broken
	}
	if c.r.r.Buffered() > 0 {
		return liveness.ErrUnasked
	}
	socket := c.netConn
	if t, ok := socket.(*tls.Conn); ok {
		socket = t.NetConn()
	}
	return liveness.Check(c.netConn, socket)
}
