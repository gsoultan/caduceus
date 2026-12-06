// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"time"

	"github.com/gsoultan/caduceus/internal/connpool"
)

// Client is a pool of connections, safe for concurrent use.
type Client struct {
	config *Config
	pool   *connpool.Pool[*Conn]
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
	c := &Client{config: &cfg}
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

// Close closes the client's connections.
func (c *Client) Close() { c.pool.Close() }

func (c *Client) acquire(ctx context.Context) (*connpool.Member[*Conn], error) {
	m, err := c.pool.Acquire(ctx, func(err error) error { return err })
	if errors.Is(err, connpool.ErrClosed) {
		return nil, ErrClosed
	}
	return m, err
}

// Do runs a command on a connection from the pool; see Conn.Do.
func (c *Client) Do(ctx context.Context, args ...any) (any, error) {
	m, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer c.pool.Release(m)
	return m.Conn.Do(ctx, args...)
}

// Pipeline runs commands in one round trip on a connection from the pool;
// see Conn.Pipeline.
func (c *Client) Pipeline(ctx context.Context, cmds [][]any) ([]any, error) {
	m, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer c.pool.Release(m)
	return m.Conn.Pipeline(ctx, cmds)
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

// Get returns a string key's value, or ErrNil.
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	v, err := c.Do(ctx, "GET", key)
	if err != nil {
		return "", err
	}
	return String(v)
}

// Set sets a key, expiring after ttl if ttl is positive, to the
// millisecond.
func (c *Client) Set(ctx context.Context, key string, value any, ttl time.Duration) error {
	args := []any{"SET", key, value}
	if ttl > 0 {
		args = append(args, "PX", int64(ttl/time.Millisecond))
	}
	_, err := c.Do(ctx, args...)
	return err
}

// Del deletes keys and returns how many there were.
func (c *Client) Del(ctx context.Context, keys ...string) (int64, error) {
	args := []any{"DEL"}
	for _, k := range keys {
		args = append(args, k)
	}
	return Int(c.Do(ctx, args...))
}

// Exists counts the keys that exist.
func (c *Client) Exists(ctx context.Context, keys ...string) (int64, error) {
	args := []any{"EXISTS"}
	for _, k := range keys {
		args = append(args, k)
	}
	return Int(c.Do(ctx, args...))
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

// HGetAll returns a hash's fields and values.
func (c *Client) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	v, err := c.Do(ctx, "HGETALL", key)
	if err != nil {
		return nil, err
	}
	return StringMap(v)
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
