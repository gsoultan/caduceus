// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package hive

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/gsoultan/caduceus/internal/connpool"
)

// Client is a pool of sessions, safe for concurrent use.
type Client struct {
	config *Config
	pool   *connpool.Pool[*Conn]
}

// NewClient makes a client. It connects as statements need sessions.
func NewClient(config *Config) (*Client, error) {
	if config == nil || config.Address == "" {
		return nil, fmt.Errorf("%w: no address", ErrInvalidConnString)
	}
	if config.HTTP {
		if _, err := config.endpoint(); err != nil {
			return nil, err
		}
	}
	limits := config.Limits.WithDefaults()
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	cfg := *config
	c := &Client{config: &cfg}
	c.pool = connpool.New(connpool.Config[*Conn]{
		Connect: func(ctx context.Context) (*Conn, error) { return Connect(ctx, c.config) },
		Recycle: func(conn *Conn) bool { return conn.t.broken() == nil && conn.busy == nil },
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

// Close closes the client's sessions.
func (c *Client) Close() { c.pool.Close() }

// Stat is the pool's statistics.
func (c *Client) Stat() *connpool.Stat { return c.pool.Stat() }

func (c *Client) acquire(ctx context.Context) (*connpool.Member[*Conn], func(), error) {
	m, err := c.pool.Acquire(ctx, func(err error) error { return err })
	if errors.Is(err, connpool.ErrClosed) {
		return nil, nil, ErrClosed
	}
	if err != nil {
		return nil, nil, err
	}
	var once sync.Once
	return m, func() { once.Do(func() { c.pool.Release(m) }) }, nil
}

// Query runs a statement on a session from the pool. The session goes
// back to the pool when the rows are closed or read to the end.
func (c *Client) Query(ctx context.Context, query string, args ...any) (*Rows, error) {
	m, release, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	return m.Conn.query(ctx, query, args, release)
}

// Exec runs a statement that returns no rows, or whose rows are not
// wanted.
func (c *Client) Exec(ctx context.Context, query string, args ...any) error {
	rows, err := c.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	return rows.Close()
}

// Schemas lists databases; see Conn.Schemas.
func (c *Client) Schemas(ctx context.Context, schemaPattern string) (*Rows, error) {
	m, release, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	return m.Conn.schemas(ctx, schemaPattern, release)
}

// Tables lists tables and views; see Conn.Tables.
func (c *Client) Tables(ctx context.Context, schemaPattern, tablePattern string, types ...string) (*Rows, error) {
	m, release, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	return m.Conn.tables(ctx, schemaPattern, tablePattern, types, release)
}

// TableColumns lists columns; see Conn.TableColumns.
func (c *Client) TableColumns(ctx context.Context, schemaPattern, tablePattern, columnPattern string) (*Rows, error) {
	m, release, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	return m.Conn.tableColumns(ctx, schemaPattern, tablePattern, columnPattern, release)
}

// WithConn runs fn with a session of its own, for statements that need
// one, such as SET or USE followed by statements that depend on them. The
// session goes back to the pool after, unless fn left it broken.
func (c *Client) WithConn(ctx context.Context, fn func(*Conn) error) error {
	m, release, err := c.acquire(ctx)
	if err != nil {
		return err
	}
	defer release()
	defer func() {
		if m.Conn.busy != nil {
			m.Conn.busy.Close()
		}
	}()
	return fn(m.Conn)
}

// Ping checks that the server answers.
func (c *Client) Ping(ctx context.Context) error {
	m, release, err := c.acquire(ctx)
	if err != nil {
		return err
	}
	defer release()
	return m.Conn.Ping(ctx)
}

// Version is the server's name and version, such as "Apache Hive 4.0.1".
func (c *Client) Version(ctx context.Context) (string, error) {
	m, release, err := c.acquire(ctx)
	if err != nil {
		return "", err
	}
	defer release()
	return m.Conn.Version(ctx)
}
