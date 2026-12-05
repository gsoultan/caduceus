// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/gsoultan/caduceus/internal/connpool"
)

// ErrPoolConfig is a PoolConfig that cannot make a pool.
var ErrPoolConfig = errors.New("neo4j: invalid pool configuration")

// DefaultMaxRetryTime bounds how long ExecuteRead and ExecuteWrite keep
// retrying a transaction.
const DefaultMaxRetryTime = 30 * time.Second

// PoolConfig is how a Pool opens its connections and how many it keeps.
type PoolConfig struct {
	// ConnConfig is how each connection is opened.
	ConnConfig *Config

	// MaxConns, MinConns, MaxConnLifetime, MaxConnIdleTime and
	// HealthCheckPeriod are as the other caduceus pools have them.
	MaxConns          int32
	MinConns          int32
	MaxConnLifetime   time.Duration
	MaxConnIdleTime   time.Duration
	HealthCheckPeriod time.Duration

	// MaxRetryTime bounds how long ExecuteRead and ExecuteWrite retry a
	// transaction that failed with a retryable error. Zero means
	// DefaultMaxRetryTime; negative does not retry.
	MaxRetryTime time.Duration
}

// ParsePoolConfig parses a connection string as ParseConfig does, reading
// the pool_ options too.
func ParsePoolConfig(connString string) (*PoolConfig, error) {
	conn, limits, err := parseConfig(connString)
	if err != nil {
		return nil, err
	}
	return &PoolConfig{
		ConnConfig: conn, MaxConns: limits.MaxConns, MinConns: limits.MinConns,
		MaxConnLifetime: limits.MaxConnLifetime, MaxConnIdleTime: limits.MaxConnIdleTime,
		HealthCheckPeriod: limits.HealthCheckPeriod,
	}, nil
}

// Pool is a pool of connections, safe for concurrent use.
//
// Run takes a connection and gives it back once its result is read to the
// end or closed; Begin's transaction keeps one until it is committed or
// rolled back. ExecuteRead and ExecuteWrite run a function in a
// transaction, retrying it on a transient error or a broken connection.
//
// Bookmarks: the pool keeps the bookmark of the last transaction it
// committed and starts every transaction after it, so that one reads what
// the one before wrote even when a cluster runs them on different members.
type Pool struct {
	config PoolConfig
	pool   *connpool.Pool[*Conn]

	bookmarks chan string
}

// NewPool parses connString with ParsePoolConfig and makes a pool on it.
func NewPool(ctx context.Context, connString string) (*Pool, error) {
	config, err := ParsePoolConfig(connString)
	if err != nil {
		return nil, err
	}
	return NewPoolConfig(ctx, config)
}

// NewPoolConfig makes a pool. It opens no connection itself; Ping finds a
// server that is not there.
func NewPoolConfig(_ context.Context, config *PoolConfig) (*Pool, error) {
	if config == nil || config.ConnConfig == nil {
		return nil, fmt.Errorf("%w: nil PoolConfig or ConnConfig", ErrPoolConfig)
	}
	c := *config
	c.ConnConfig = config.ConnConfig.Copy()
	limits := connpool.Limits{
		MaxConns: c.MaxConns, MinConns: c.MinConns, MaxConnLifetime: c.MaxConnLifetime,
		MaxConnIdleTime: c.MaxConnIdleTime, HealthCheckPeriod: c.HealthCheckPeriod,
	}.WithDefaults()
	if err := limits.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPoolConfig, err)
	}
	if c.MaxRetryTime == 0 {
		c.MaxRetryTime = DefaultMaxRetryTime
	}
	p := &Pool{config: c, bookmarks: make(chan string, 1)}
	p.bookmarks <- ""
	p.pool = connpool.New(connpool.Config[*Conn]{
		Connect: func(ctx context.Context) (*Conn, error) { return ConnectConfig(ctx, p.config.ConnConfig) },
		Recycle: func(c *Conn) bool { return !c.closed && c.result == nil && c.tx == nil },
		Probe:   (*Conn).CheckConn,
		Limits:  limits,
	})
	return p, nil
}

func wrapPoolErr(err error) error {
	if errors.Is(err, connpool.ErrClosed) {
		return ErrClosed
	}
	return err
}

func (p *Pool) acquire(ctx context.Context) (*connpool.Member[*Conn], error) {
	m, err := p.pool.Acquire(ctx, func(err error) error { return err })
	return m, wrapPoolErr(err)
}

// bookmark is the last committed transaction's bookmark.
func (p *Pool) bookmark() string {
	b := <-p.bookmarks
	p.bookmarks <- b
	return b
}

func (p *Pool) setBookmark(b string) {
	if b == "" {
		return
	}
	<-p.bookmarks
	p.bookmarks <- b
}

func (p *Pool) txConfig(config TxConfig) TxConfig {
	if len(config.Bookmarks) == 0 {
		if b := p.bookmark(); b != "" {
			config.Bookmarks = []string{b}
		}
	}
	return config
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

// Run runs an auto-commit query on a connection of the pool, which the
// result gives back once it is read to the end or closed.
func (p *Pool) Run(ctx context.Context, query string, params map[string]any) (*Result, error) {
	return p.RunWithConfig(ctx, query, params, TxConfig{})
}

// RunWithConfig runs an auto-commit query as config says.
func (p *Pool) RunWithConfig(ctx context.Context, query string, params map[string]any, config TxConfig) (*Result, error) {
	m, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	r, err := m.Conn.RunWithConfig(ctx, query, params, p.txConfig(config))
	if err != nil {
		p.pool.Release(m)
		return nil, err
	}
	r.onClose = func() {
		p.setBookmark(r.summary.Bookmark)
		p.pool.Release(m)
	}
	return r, nil
}

// Begin starts a transaction on a connection of the pool, which the
// transaction gives back once it is committed or rolled back.
func (p *Pool) Begin(ctx context.Context, config TxConfig) (*Tx, error) {
	m, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := m.Conn.BeginTx(ctx, p.txConfig(config))
	if err != nil {
		p.pool.Release(m)
		return nil, err
	}
	tx.onClose = func() {
		p.setBookmark(m.Conn.bookmark)
		p.pool.Release(m)
	}
	return tx, nil
}

// ExecuteRead runs fn in a read-only transaction, retrying as ExecuteWrite
// does.
func (p *Pool) ExecuteRead(ctx context.Context, fn func(*Tx) error) error {
	return p.execute(ctx, TxConfig{ReadOnly: true}, fn)
}

// ExecuteWrite runs fn in a transaction and commits it. A transient error
// or a broken connection, from fn's queries or the commit, has the whole
// transaction run again, fn included, with a growing pause between tries,
// until MaxRetryTime has passed. fn must therefore be safe to run more than
// once. An error fn returns of its own rolls the transaction back and is
// returned.
func (p *Pool) ExecuteWrite(ctx context.Context, fn func(*Tx) error) error {
	return p.execute(ctx, TxConfig{}, fn)
}

// ExecuteWriteWithConfig is ExecuteWrite as config says.
func (p *Pool) ExecuteWriteWithConfig(ctx context.Context, config TxConfig, fn func(*Tx) error) error {
	return p.execute(ctx, config, fn)
}

func (p *Pool) execute(ctx context.Context, config TxConfig, fn func(*Tx) error) error {
	deadline := time.Now().Add(p.config.MaxRetryTime)
	delay := time.Second
	for attempt := 0; ; attempt++ {
		err := p.attempt(ctx, config, fn)
		if err == nil || !IsRetryable(err) || p.config.MaxRetryTime < 0 || ctx.Err() != nil {
			return err
		}
		wait := delay/2 + rand.N(delay)
		if time.Now().Add(wait).After(deadline) {
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(err, ctx.Err())
		case <-timer.C:
		}
		delay = min(delay*2, 8*time.Second)
	}
}

func (p *Pool) attempt(ctx context.Context, config TxConfig, fn func(*Tx) error) (err error) {
	tx, err := p.Begin(ctx, config)
	if err != nil {
		return err
	}
	defer func() {
		if r := recover(); r != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			panic(r)
		}
	}()
	if err := fn(tx); err != nil {
		if rerr := tx.Rollback(ctx); rerr != nil && !errors.Is(rerr, ErrClosed) {
			return errors.Join(err, rerr)
		}
		return err
	}
	_, err = tx.Commit(ctx)
	return err
}

// Stat reports on the pool's connections.
func (p *Pool) Stat() *connpool.Stat { return p.pool.Stat() }

// Close closes the pool's connections, those idle at once and those in use
// as they are given back.
func (p *Pool) Close() { p.pool.Close() }
