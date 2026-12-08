// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/connpool"
)

// Client is a pool of connections, safe for concurrent use.
//
// Commands from many goroutines share a few connections, written together
// and answered in order, so that a burst of callers costs a system call or
// two rather than one per command; see Config.Multiplex. A command that
// blocks or changes its connection's state, such as BLPOP, XREAD, MULTI or
// SUBSCRIBE, takes a connection of its own from the pool instead.
type Client struct {
	config *Config
	pool   *connpool.Pool[*Conn]

	// shared are the shared connections, opened as needed; nil when
	// Multiplex turns sharing off.
	shared []atomic.Pointer[shared]
	next   atomic.Uint32
	// opening is held while a shared connection opens; a channel, so that
	// a caller waiting for it can give up.
	opening chan struct{}
	closed  atomic.Bool
	wg      sync.WaitGroup
	// busy counts the commands in flight. One alone runs on a pooled
	// connection, which answers it without passing it between goroutines;
	// with others about, it shares.
	busy atomic.Int32
	// cache is the client-side cache, nil when Config.CacheSize turns it
	// off; cacheOff is set once a connection could not track keys for it.
	cache    *cache
	cacheOff atomic.Bool
}

// NewClient makes a client. It connects as commands need connections.
func NewClient(config *Config) (*Client, error) {
	if config == nil || config.Address == "" {
		return nil, fmt.Errorf("%w: no address", ErrInvalidConnString)
	}
	limits := config.Limits.WithDefaults()
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	cfg := *config
	c := &Client{config: &cfg, opening: make(chan struct{}, 1)}
	switch n := cfg.Multiplex; {
	case n == 0:
		c.shared = make([]atomic.Pointer[shared], defaultMultiplex)
	case n > 0:
		c.shared = make([]atomic.Pointer[shared], n)
	}
	if cfg.CacheSize > 0 && c.shared != nil {
		ttl := cfg.CacheTTL
		if ttl == 0 {
			ttl = time.Minute
		}
		c.cache = newCache(cfg.CacheSize, ttl)
	}
	c.pool = connpool.New(connpool.Config[*Conn]{
		Connect: func(ctx context.Context) (*Conn, error) { return Connect(ctx, c.config) },
		Recycle: func(conn *Conn) bool { return conn.broken == nil },
		Probe:   func(conn *Conn) error { return conn.check() },
		Limits:  limits,
	})
	return c, nil
}

// Open parses connString with ParseConfig, makes a client and checks that
// it can connect.
func Open(ctx context.Context, connString string) (*Client, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	c, err := NewClient(config)
	if err != nil {
		return nil, err
	}
	if err := c.Ping(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// defaultMultiplex is how many shared connections a client opens, at most,
// unless Config.Multiplex says otherwise.
const defaultMultiplex = 2

// Close closes the client's connections. Commands still waiting fail with
// ErrClosed.
func (c *Client) Close() {
	c.opening <- struct{}{}
	c.closed.Store(true)
	<-c.opening
	for i := range c.shared {
		if s := c.shared[i].Load(); s != nil {
			s.stop(ErrClosed)
		}
	}
	c.wg.Wait()
	c.pool.Close()
}

// sharedConn returns a shared connection, opening it if need be.
func (c *Client) sharedConn(ctx context.Context) (*shared, error) {
	i := 0
	if len(c.shared) > 1 {
		i = int(c.next.Add(1) % uint32(len(c.shared)))
	}
	if s := c.shared[i].Load(); s != nil && !s.dead.Load() {
		return s, nil
	}
	select {
	case c.opening <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-c.opening }()
	if c.closed.Load() {
		return nil, ErrClosed
	}
	if s := c.shared[i].Load(); s != nil && !s.dead.Load() {
		return s, nil
	}
	conn, err := Connect(ctx, c.config)
	if err != nil {
		return nil, err
	}
	var tracked *cache
	if c.cache != nil && !c.cacheOff.Load() {
		if conn.Protocol() == 3 {
			_, err = conn.Do(ctx, "CLIENT", "TRACKING", "ON", "OPTIN")
		}
		var e *Error
		switch {
		case conn.Protocol() != 3 || errors.As(err, &e):
			// RESP2 has no push messages to invalidate with, and a server
			// before Redis 6 no tracking: GetCached is Get.
			c.cacheOff.Store(true)
		case err != nil:
			conn.Close(context.Background())
			return nil, err
		default:
			tracked = c.cache
		}
	}
	s := startShared(conn, &c.wg, tracked)
	c.shared[i].Store(s)
	return s, nil
}

// call runs a round trip: what encode writes, want replies read with parse
// (reader.reply if nil). One reply comes back as rep; more in replies.
// shareable says the commands may go on a shared connection.
func (c *Client) call(ctx context.Context, shareable bool, want int, encode func(*cmdBuf) error, parse parser) (replies []any, rep reply, err error) {
	alone := c.busy.Add(1) == 1
	defer c.busy.Add(-1)
	if !shareable || alone || c.shared == nil {
		m, err := c.acquire(ctx)
		if err != nil {
			return nil, rep, err
		}
		defer c.pool.Release(m)
		return m.Conn.roundTrip(ctx, want, encode, parse)
	}
	if err := ctx.Err(); err != nil {
		return nil, rep, err
	}
	for retried := false; ; retried = true {
		if c.closed.Load() {
			return nil, rep, ErrClosed
		}
		s, err := c.sharedConn(ctx)
		if err != nil {
			return nil, rep, err
		}
		cl := newCall(want, parse)
		if err := s.enqueue(ctx, cl, encode); err != nil {
			cl.recycle()
			var unsent errUnsent
			if errors.As(err, &unsent) {
				// The connection had failed before this call was
				// sent: another can take it, once.
				if !retried {
					continue
				}
				return nil, rep, unsent.err
			}
			return nil, rep, err
		}
		return cl.wait(ctx, s)
	}
}

// Do runs a command and returns its reply; see Conn.Do.
func (c *Client) Do(ctx context.Context, args ...any) (any, error) {
	if len(args) == 0 {
		return nil, errors.New("redis: an empty command")
	}
	_, rep, err := c.call(ctx, !dedicated(args), 1, func(w *cmdBuf) error { return w.command(args) }, nil)
	if err != nil {
		return nil, err
	}
	if e, ok := rep.v.(*Error); ok {
		return nil, e
	}
	return rep.v, nil
}

// Pipeline runs commands in one round trip; see Conn.Pipeline.
func (c *Client) Pipeline(ctx context.Context, cmds [][]any) ([]any, error) {
	if len(cmds) == 0 {
		return nil, nil
	}
	shareable := true
	for _, cmd := range cmds {
		if len(cmd) == 0 {
			return nil, errors.New("redis: an empty command")
		}
		if dedicated(cmd) {
			shareable = false
		}
	}
	replies, rep, err := c.call(ctx, shareable, len(cmds), func(w *cmdBuf) error { return w.commands(cmds) }, nil)
	if err == nil && len(cmds) == 1 {
		replies = []any{rep.v}
	}
	return replies, err
}

// WithConn runs fn with a connection of its own, for commands that need
// one, such as WATCH and MULTI. The connection goes back to the pool after,
// unless fn left it broken.
func (c *Client) WithConn(ctx context.Context, fn func(*Conn) error) error {
	m, err := c.acquire(ctx)
	if err != nil {
		return err
	}
	defer c.pool.Release(m)
	return fn(m.Conn)
}

// strings runs a command of string arguments, reading its reply with parse.
func (c *Client) strings(ctx context.Context, parse parser, args ...string) (reply, error) {
	_, rep, err := c.call(ctx, true, 1, func(w *cmdBuf) error { w.strings(args...); return nil }, parse)
	if err == nil {
		if e, ok := rep.v.(*Error); ok {
			return rep, e
		}
	}
	return rep, err
}

func (c *Client) acquire(ctx context.Context) (*connpool.Member[*Conn], error) {
	m, err := c.pool.Acquire(ctx, func(err error) error { return err })
	if errors.Is(err, connpool.ErrClosed) {
		return nil, ErrClosed
	}
	return m, err
}

// Ping checks that the server answers.
func (c *Client) Ping(ctx context.Context) error {
	_, err := c.Do(ctx, "PING")
	return err
}

// Stat is the pool's statistics.
func (c *Client) Stat() *connpool.Stat { return c.pool.Stat() }

// ErrNil is a key that does not exist, or a nil reply where a value was
// expected.
var ErrNil = errors.New("redis: nil")

// GetCached is Get, served from the client-side cache when Config.CacheSize
// turns it on: a value read once is read again from the client's memory,
// with no round trip, until the server says it changed, expired or was
// evicted, the cache's CacheTTL passes, or room is needed. A key that does
// not exist is cached as ErrNil.
func (c *Client) GetCached(ctx context.Context, key string) (string, error) {
	ca := c.cache
	if ca == nil || c.cacheOff.Load() {
		return c.Get(ctx, key)
	}
	if e, ok := ca.get(key); ok {
		if e.missing {
			return "", ErrNil
		}
		return e.value, nil
	}
	replies, err := c.fill(ctx, key)
	if err != nil {
		return "", err
	}
	for _, r := range replies {
		if e, ok := r.(*Error); ok {
			return "", e
		}
	}
	return String(replies[1])
}

// fill reads key for the cache, on a shared connection, which tracks it:
// CLIENT CACHING YES, GET and PTTL, which the connection's reader caches as
// it reads them; see shared.readLoop.
func (c *Client) fill(ctx context.Context, key string) ([]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.busy.Add(1)
	defer c.busy.Add(-1)
	for retried := false; ; retried = true {
		if c.closed.Load() {
			return nil, ErrClosed
		}
		s, err := c.sharedConn(ctx)
		if err != nil {
			return nil, err
		}
		if s.cache == nil {
			// The connection could not track keys.
			v, err := c.Get(ctx, key)
			return []any{"OK", v, int64(-1)}, err
		}
		cl := newCall(3, nil)
		cl.fill, cl.fillKey = true, key
		if err := s.enqueue(ctx, cl, func(w *cmdBuf) error {
			w.strings("CLIENT", "CACHING", "YES")
			w.strings("GET", key)
			w.strings("PTTL", key)
			return nil
		}); err != nil {
			cl.recycle()
			var unsent errUnsent
			if errors.As(err, &unsent) {
				if !retried {
					continue
				}
				return nil, unsent.err
			}
			return nil, err
		}
		replies, _, err := cl.wait(ctx, s)
		return replies, err
	}
}

// Get returns a string key's value, or ErrNil.
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	rep, err := c.strings(ctx, parseString, "GET", key)
	if err != nil || rep.typed {
		return rep.s, err
	}
	return String(rep.v)
}

// Set sets a key, expiring after ttl if ttl is positive, to the
// millisecond.
func (c *Client) Set(ctx context.Context, key string, value any, ttl time.Duration) error {
	_, rep, err := c.call(ctx, true, 1, func(w *cmdBuf) error {
		n := 3
		if ttl > 0 {
			n = 5
		}
		w.b = appendHeader(w.b, '*', n)
		w.b = appendBulkString(w.b, "SET")
		w.bulkString(key)
		if err := w.arg(value); err != nil {
			return fmt.Errorf("redis: the value: %w", err)
		}
		if ttl > 0 {
			var scratch [20]byte
			w.b = appendBulkString(w.b, "PX")
			w.b = appendBulk(w.b, strconv.AppendInt(scratch[:0], int64(ttl/time.Millisecond), 10))
		}
		return nil
	}, nil)
	if err == nil {
		if e, ok := rep.v.(*Error); ok {
			return e
		}
	}
	return err
}

// SetString is Set for a string value, which, not boxed into an interface,
// costs no allocation. A value of 64 KiB or more is sent from where it lies,
// not copied.
func (c *Client) SetString(ctx context.Context, key, value string, ttl time.Duration) error {
	_, rep, err := c.call(ctx, true, 1, func(w *cmdBuf) error {
		n := 3
		if ttl > 0 {
			n = 5
		}
		w.b = appendHeader(w.b, '*', n)
		w.b = appendBulkString(w.b, "SET")
		w.bulkString(key)
		w.value(value)
		if ttl > 0 {
			var scratch [20]byte
			w.b = appendBulkString(w.b, "PX")
			w.b = appendBulk(w.b, strconv.AppendInt(scratch[:0], int64(ttl/time.Millisecond), 10))
		}
		return nil
	}, nil)
	if err == nil {
		if e, ok := rep.v.(*Error); ok {
			return e
		}
	}
	return err
}

// MGet returns the values of keys, in order, a key that does not exist, or
// is not a string, as an empty string; Do("MGET", ...) tells them apart.
// The values share a few allocations rather than one each, so one of them
// kept keeps the memory of the others it shares with.
func (c *Client) MGet(ctx context.Context, keys ...string) ([]string, error) {
	if len(keys) == 0 {
		return nil, errors.New("redis: MGet needs a key")
	}
	_, rep, err := c.call(ctx, true, 1, func(w *cmdBuf) error {
		w.b = appendHeader(w.b, '*', 1+len(keys))
		w.b = appendBulkString(w.b, "MGET")
		for _, k := range keys {
			w.bulkString(k)
		}
		return nil
	}, parseStringSlice)
	if err != nil || rep.typed {
		return rep.ss, err
	}
	if e, ok := rep.v.(*Error); ok {
		return nil, e
	}
	return nil, fmt.Errorf("redis: a %T reply to MGET", rep.v)
}

// Del deletes keys and returns how many there were.
func (c *Client) Del(ctx context.Context, keys ...string) (int64, error) {
	return c.keysInt(ctx, "DEL", keys)
}

// keysInt runs a command of keys whose reply is an integer.
func (c *Client) keysInt(ctx context.Context, name string, keys []string) (int64, error) {
	_, rep, err := c.call(ctx, true, 1, func(w *cmdBuf) error {
		w.b = appendHeader(w.b, '*', 1+len(keys))
		w.b = appendBulkString(w.b, name)
		for _, k := range keys {
			w.bulkString(k)
		}
		return nil
	}, nil)
	return Int(rep.v, err)
}

// Exists counts the keys that exist.
func (c *Client) Exists(ctx context.Context, keys ...string) (int64, error) {
	return c.keysInt(ctx, "EXISTS", keys)
}

// Expire sets a key's time to live, to the millisecond, reporting whether
// the key exists.
func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	n, err := Int(c.Do(ctx, "PEXPIRE", key, int64(ttl/time.Millisecond)))
	return n == 1, err
}

// HSet sets a hash's fields, given as name and value pairs, and returns
// how many were new.
func (c *Client) HSet(ctx context.Context, key string, fieldValues ...any) (int64, error) {
	if len(fieldValues) == 0 || len(fieldValues)%2 != 0 {
		return 0, errors.New("redis: HSet takes field and value pairs")
	}
	return Int(c.Do(ctx, append([]any{"HSET", key}, fieldValues...)...))
}

// HGetAll returns a hash's fields and values. They share a few allocations
// rather than one each, as MGet's do.
func (c *Client) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	rep, err := c.strings(ctx, parseStringMap, "HGETALL", key)
	if err != nil || rep.typed {
		return rep.m, err
	}
	return StringMap(rep.v)
}

// String reads a reply as a string. Nil is ErrNil.
func String(v any) (string, error) {
	switch v := v.(type) {
	case string:
		return v, nil
	case nil:
		return "", ErrNil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64), nil
	case Verbatim:
		return v.Text, nil
	case *big.Int:
		return v.String(), nil
	case *Error:
		return "", v
	}
	return "", fmt.Errorf("redis: a %T reply is not a string", v)
}

// Int reads a reply as an integer, passing on err if it is not nil.
func Int(v any, err error) (int64, error) {
	if err != nil {
		return 0, err
	}
	switch v := v.(type) {
	case int64:
		return v, nil
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("redis: %q is not an integer", v)
		}
		return n, nil
	case nil:
		return 0, ErrNil
	case *Error:
		return 0, v
	}
	return 0, fmt.Errorf("redis: a %T reply is not an integer", v)
}

// StringMap reads a map reply, or a RESP2 array of pairs, as strings.
func StringMap(v any) (map[string]string, error) {
	out := map[string]string{}
	switch v := v.(type) {
	case Map:
		for k, x := range v {
			s, err := String(x)
			if err != nil && !errors.Is(err, ErrNil) {
				return nil, err
			}
			out[k] = s
		}
	case []any:
		if len(v)%2 != 0 {
			return nil, fmt.Errorf("%w: an odd number of map elements", ErrProtocol)
		}
		for i := 0; i < len(v); i += 2 {
			k, err := String(v[i])
			if err != nil {
				return nil, err
			}
			s, err := String(v[i+1])
			if err != nil && !errors.Is(err, ErrNil) {
				return nil, err
			}
			out[k] = s
		}
	case nil:
	default:
		return nil, fmt.Errorf("redis: a %T reply is not a map", v)
	}
	return out, nil
}
