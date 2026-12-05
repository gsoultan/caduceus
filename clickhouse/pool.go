// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/connpool"
	"github.com/gsoultan/caduceus/internal/leak"
)

// ErrPoolClosed is a Pool used after Close.
var ErrPoolClosed = errors.New("clickhouse: the pool is closed")

// ErrPoolConfig is a PoolConfig that cannot make a pool.
var ErrPoolConfig = errors.New("clickhouse: invalid pool configuration")

// Defaults a PoolConfig falls back to for a field left at zero, the same as
// package caduceus's for PostgreSQL.
const (
	DefaultPoolMaxConnLifetime   = connpool.DefaultMaxConnLifetime
	DefaultPoolMaxConnIdleTime   = connpool.DefaultMaxConnIdleTime
	DefaultPoolHealthCheckPeriod = connpool.DefaultHealthCheckPeriod
)

// PoolConfig is how a Pool opens its connections and how many it keeps. The
// fields are named as package caduceus's PoolConfig names them. A negative
// duration turns that behaviour off.
type PoolConfig struct {
	// ConnConfig is how each connection is opened, Tracer included. The
	// pool opens every one from a copy.
	ConnConfig *Config

	// MaxConns bounds the connections open at once, in use or idle. Zero
	// means 4 or GOMAXPROCS, whichever is more.
	MaxConns int32
	// MinConns is how many connections the pool keeps open while idle,
	// opened in the background.
	MinConns int32
	// MaxConnLifetime closes a connection this long after it was opened,
	// when it is next idle. Zero means DefaultPoolMaxConnLifetime.
	MaxConnLifetime time.Duration
	// MaxConnIdleTime closes a connection left idle this long. Zero means
	// DefaultPoolMaxConnIdleTime.
	MaxConnIdleTime time.Duration
	// HealthCheckPeriod is how often idle connections past their lifetime
	// or idle time are closed, and the pool topped up to MinConns. Zero
	// means DefaultPoolHealthCheckPeriod.
	HealthCheckPeriod time.Duration

	// AfterConnect runs on each new connection before it is first handed
	// out. An error closes the connection and fails the acquire that opened
	// it.
	AfterConnect func(ctx context.Context, conn *Conn) error

	// LeakTimeout, if positive, reports each connection held longer than
	// this, once: rows not read to the end or closed, a QueryRow not
	// scanned, a transaction not committed or rolled back, or an Acquire
	// not released. The report goes to OnLeak, or as a warning to
	// log/slog's default logger if OnLeak is nil, with the stack of the
	// call that took the connection. It is off by default, since each call
	// then records its stack.
	LeakTimeout time.Duration
	OnLeak      func(LeakReport)
}

// LeakReport is a connection held longer than PoolConfig.LeakTimeout: how
// long it had been held, and the stack of the call that took it.
type LeakReport = leak.Report

// ParsePoolConfig parses a connection string as ParseConfig does, and reads
// pool_max_conns, pool_min_conns, pool_max_conn_lifetime,
// pool_max_conn_idle_time and pool_health_check_period from it, as package
// caduceus and pgxpool do, rather than sending them as query settings.
// Durations are Go durations, such as 30m.
func ParsePoolConfig(connString string) (*PoolConfig, error) {
	conn, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	var limits connpool.Limits
	for key, value := range conn.Settings {
		ok, err := limits.Setting(key, value)
		if err != nil {
			return nil, fmt.Errorf("clickhouse: %w", err)
		}
		if ok {
			delete(conn.Settings, key)
		}
	}
	return &PoolConfig{
		ConnConfig: conn, MaxConns: limits.MaxConns, MinConns: limits.MinConns,
		MaxConnLifetime: limits.MaxConnLifetime, MaxConnIdleTime: limits.MaxConnIdleTime,
		HealthCheckPeriod: limits.HealthCheckPeriod,
	}, nil
}

// Copy returns a copy of the configuration, with its own ConnConfig.
func (c *PoolConfig) Copy() *PoolConfig {
	clone := *c
	if c.ConnConfig != nil {
		clone.ConnConfig = c.ConnConfig.Copy()
	}
	return &clone
}

func (c *PoolConfig) limits() connpool.Limits {
	return connpool.Limits{
		MaxConns: c.MaxConns, MinConns: c.MinConns, MaxConnLifetime: c.MaxConnLifetime,
		MaxConnIdleTime: c.MaxConnIdleTime, HealthCheckPeriod: c.HealthCheckPeriod,
	}
}

// Pool is a pool of connections, safe for concurrent use, and what most
// programs hold in place of a Conn.
//
// Exec, Query, QueryRow and PrepareBatch each take a connection and give it
// back when they are done with it: Exec at once, Query's rows once they have
// been read to the end or closed, QueryRow's row once it is scanned, and a
// batch once it is sent or aborted. Rows left open, and a batch left
// unsent, keep their connection.
//
// What comes back is the package's own *Rows, *Row and *Batch, so
// CollectRows and the RowTo functions work on a Pool as they do on a Conn.
//
// ClickHouse has no transactions and no session state the native protocol
// carries from one query to the next, so a connection is given back as it
// is, at no round trip. One closed, in the middle of a result, or past
// MaxConnLifetime is closed rather than kept. One idle for longer than a
// second is checked as it is handed out, without a round trip, for a server
// that hung up on it meanwhile.
type Pool struct {
	config PoolConfig
	pool   *connpool.Pool[*Conn]
}

// NewPool parses connString with ParsePoolConfig and opens a pool on it.
func NewPool(ctx context.Context, connString string) (*Pool, error) {
	config, err := ParsePoolConfig(connString)
	if err != nil {
		return nil, err
	}
	return NewPoolConfig(ctx, config)
}

// NewPoolConfig opens a pool. It opens no connection itself: Ping finds a
// server that is not there. MinConns are opened in the background.
func NewPoolConfig(_ context.Context, config *PoolConfig) (*Pool, error) {
	if config == nil || config.ConnConfig == nil {
		return nil, fmt.Errorf("%w: nil PoolConfig or ConnConfig", ErrPoolConfig)
	}
	c := *config.Copy()
	limits := c.limits().WithDefaults()
	if err := limits.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPoolConfig, err)
	}
	c.MaxConns, c.MaxConnLifetime, c.MaxConnIdleTime, c.HealthCheckPeriod = limits.MaxConns, limits.MaxConnLifetime, limits.MaxConnIdleTime, limits.HealthCheckPeriod
	p := &Pool{config: c}
	p.pool = connpool.New(connpool.Config[*Conn]{
		Connect:     p.connect,
		Recycle:     recycle,
		Probe:       (*Conn).CheckConn,
		Limits:      limits,
		LeakTimeout: config.LeakTimeout,
		OnLeak:      config.OnLeak,
	})
	return p, nil
}

// Config returns a copy of the pool's configuration, defaults filled in.
func (p *Pool) Config() *PoolConfig { return p.config.Copy() }

func (p *Pool) connect(ctx context.Context) (*Conn, error) {
	conn, err := ConnectConfig(ctx, p.config.ConnConfig.Copy())
	if err != nil {
		return nil, err
	}
	if p.config.AfterConnect == nil {
		return conn, nil
	}
	// The connection is closed if AfterConnect fails or panics.
	kept := false
	defer func() {
		if !kept {
			_ = conn.Close(context.WithoutCancel(ctx))
		}
	}()
	if err := p.config.AfterConnect(ctx, conn); err != nil {
		return nil, fmt.Errorf("clickhouse: AfterConnect: %w", err)
	}
	kept = true
	return conn, nil
}

// recycle reports whether c can go to the next caller.
func recycle(c *Conn) bool { return !c.IsClosed() && !c.Busy() }

func (p *Pool) acquire(ctx context.Context) (*connpool.Member[*Conn], error) {
	m, err := p.pool.Acquire(ctx, func(err error) error {
		return fmt.Errorf("clickhouse: waiting for a pool connection: %w", err)
	})
	if errors.Is(err, connpool.ErrClosed) {
		return nil, ErrPoolClosed
	}
	return m, err
}

// Acquire takes a connection for the caller's own use, until Release: for
// work that needs one connection throughout, such as a temporary table.
func (p *Pool) Acquire(ctx context.Context) (*PoolConn, error) {
	m, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	return &PoolConn{Conn: m.Conn, pool: p, member: m}, nil
}

// Exec runs a statement on a connection of the pool; see Conn.Exec.
func (p *Pool) Exec(ctx context.Context, sql string, args ...any) (Result, error) {
	m, err := p.acquire(ctx)
	if err != nil {
		return Result{}, err
	}
	defer p.pool.Release(m)
	return m.Conn.Exec(ctx, sql, args...)
}

// Query runs a query on a connection of the pool, which is given back when
// the rows end or are closed; see Conn.Query.
func (p *Pool) Query(ctx context.Context, sql string, args ...any) (*Rows, error) {
	m, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	held := false
	defer p.pool.ReleaseUnless(m, &held)
	rows, err := m.Conn.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	held = true
	p.holdUntilDone(rows, m)
	return rows, nil
}

// QueryRow runs a query for its first row on a connection of the pool, which
// is given back once the row is scanned; see Conn.QueryRow.
func (p *Pool) QueryRow(ctx context.Context, sql string, args ...any) *Row {
	m, err := p.acquire(ctx)
	if err != nil {
		return &Row{err: err}
	}
	held := false
	defer p.pool.ReleaseUnless(m, &held)
	row := m.Conn.QueryRow(ctx, sql, args...)
	if row.err != nil {
		return row
	}
	held = true
	p.holdUntilDone(row.rows, m)
	return row
}

// holdUntilDone gives m back when rows end, or now if they already have.
func (p *Pool) holdUntilDone(rows *Rows, m *connpool.Member[*Conn]) {
	if rows.done {
		p.pool.Release(m)
		return
	}
	rows.giveBack = p.pool.ReleaseOnce(m)
}

// PrepareBatch starts an INSERT on a connection of the pool, given back when
// the batch is sent or aborted; see Conn.PrepareBatch.
func (p *Pool) PrepareBatch(ctx context.Context, sql string) (*Batch, error) {
	m, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	held := false
	defer p.pool.ReleaseUnless(m, &held)
	b, err := m.Conn.PrepareBatch(ctx, sql)
	if err != nil {
		return nil, err
	}
	b.release, held = p.pool.ReleaseOnce(m), true
	return b, nil
}

// Ping takes a connection and makes a round trip on it.
func (p *Pool) Ping(ctx context.Context) error {
	m, err := p.acquire(ctx)
	if err != nil {
		return err
	}
	defer p.pool.Release(m)
	return m.Conn.Ping(ctx)
}

// Stat returns a snapshot of the pool's connections and counters.
func (p *Pool) Stat() *PoolStat { return p.pool.Stat() }

// PoolStat is a snapshot of a Pool, with the methods pgxpool's Stat had.
type PoolStat = connpool.Stat

// Close closes the idle connections and stops the health check; connections
// in use are closed as they are given back. A Pool used after Close fails
// with ErrPoolClosed.
func (p *Pool) Close() { p.pool.Close() }

// PoolConn is a connection taken from a Pool with Acquire. It is a Conn in
// every way, until Release gives it back; it must not be used after.
type PoolConn struct {
	*Conn
	pool     *Pool
	member   *connpool.Member[*Conn]
	released atomic.Bool
}

// Release gives the connection back to its pool. It is idempotent.
func (c *PoolConn) Release() {
	if c.released.CompareAndSwap(false, true) {
		c.pool.pool.Release(c.member)
	}
}

// Hijack takes the connection out of the pool for good: Release then does
// nothing, and closing it is the caller's. It returns nil after Release.
func (c *PoolConn) Hijack() *Conn {
	if !c.released.CompareAndSwap(false, true) {
		return nil
	}
	return c.pool.pool.Hijack(c.member)
}
