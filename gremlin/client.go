// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package gremlin

import (
	"context"
	"errors"
	"fmt"

	"github.com/gsoultan/caduceus/internal/connpool"
)

// Client is a pool of connections, safe for concurrent use.
type Client struct {
	config *Config
	pool   *connpool.Pool[*Conn]
}

// NewClient makes a client. It connects as requests need connections.
func NewClient(config *Config) (*Client, error) {
	if config == nil || config.Address == "" {
		return nil, fmt.Errorf("%w: no address", ErrInvalidConnString)
	}
	if _, err := config.endpoint(); err != nil {
		return nil, err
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

// Stat is the pool's statistics.
func (c *Client) Stat() *connpool.Stat { return c.pool.Stat() }

func (c *Client) with(ctx context.Context, fn func(*Conn) error) error {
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

// Submit runs a script on a connection from the pool and returns all its
// results; see Conn.Submit.
func (c *Client) Submit(ctx context.Context, script string, bindings map[string]any) ([]any, error) {
	var out []any
	err := c.with(ctx, func(conn *Conn) error {
		var err error
		out, err = conn.Submit(ctx, script, bindings)
		return err
	})
	return out, err
}

// Stream runs a script on a connection from the pool, calling fn for each
// result; see Conn.Stream.
func (c *Client) Stream(ctx context.Context, script string, bindings map[string]any, fn func(any) error) error {
	return c.with(ctx, func(conn *Conn) error { return conn.Stream(ctx, script, bindings, fn) })
}

// Ping checks that the server answers a WebSocket ping.
func (c *Client) Ping(ctx context.Context) error {
	return c.with(ctx, func(conn *Conn) error { return conn.Ping(ctx) })
}
