// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package nebula

import (
	"context"
	"errors"
	"fmt"

	"github.com/gsoultan/caduceus/internal/connpool"
)

// Client is a pool of sessions, safe for concurrent use.
type Client struct {
	config *Config
	pool   *connpool.Pool[*Conn]
}

// NewClient makes a client. It connects as statements need sessions.
func NewClient(config *Config) (*Client, error) {
	if config == nil || len(config.Addresses) == 0 {
		return nil, fmt.Errorf("%w: no address", ErrInvalidConnString)
	}
	limits := config.Limits.WithDefaults()
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	cfg := &Config{
		Addresses: append([]string(nil), config.Addresses...), User: config.User, Password: config.Password,
		Space: config.Space, TLS: config.TLS, MaxMessageSize: config.MaxMessageSize,
		ConnectTimeout: config.ConnectTimeout, DialContext: config.DialContext, Limits: config.Limits,
	}
	c := &Client{config: cfg}
	c.pool = connpool.New(connpool.Config[*Conn]{
		Connect: func(ctx context.Context) (*Conn, error) { return Connect(ctx, c.config) },
		// A session that left its space is not the one the pool hands out.
		Recycle: func(conn *Conn) bool { return conn.broken == nil && conn.space == conn.home },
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

// Close signs the client's sessions out.
func (c *Client) Close() { c.pool.Close() }

// Stat is the pool's statistics.
func (c *Client) Stat() *connpool.Stat { return c.pool.Stat() }

// WithConn runs fn with a session of its own, for statements that depend
// on each other, such as USE followed by statements in that space. The
// session goes back to the pool after, unless fn broke it or left it in
// another space.
func (c *Client) WithConn(ctx context.Context, fn func(*Conn) error) error {
	m, err := c.pool.Acquire(ctx, func(err error) error { return err })
	if errors.Is(err, connpool.ErrClosed) {
		return ErrClosed
	}
	if err != nil {
		return err
	}
	defer c.pool.Release(m)
	return fn(m.Conn)
}

// Execute runs a statement on a session from the pool; see Conn.Execute.
// A session the server has dropped is replaced, and the statement, which
// never ran, is sent again once.
func (c *Client) Execute(ctx context.Context, stmt string, params map[string]any) (*ResultSet, error) {
	var rs *ResultSet
	run := func(conn *Conn) error {
		var err error
		rs, err = conn.Execute(ctx, stmt, params)
		return err
	}
	err := c.WithConn(ctx, run)
	if sessionLost(err) {
		err = c.WithConn(ctx, run)
	}
	return rs, err
}

// Ping checks that a session works.
func (c *Client) Ping(ctx context.Context) error {
	return c.WithConn(ctx, func(conn *Conn) error { return conn.Ping(ctx) })
}
