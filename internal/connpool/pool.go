// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package connpool is the connection pool of the mysql, mssql and clickhouse
// packages: package caduceus's pool with the connection a type parameter, so
// each driver wraps it in a Pool of its own that hands back its own Rows, Row
// and Tx. What a connection needs done to it, opened, reset or checked, the
// driver says in Config.
package connpool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/leak"
)

// ErrClosed is a Pool used after Close.
var ErrClosed = errors.New("the pool is closed")

// IdleProbeAfter is how long a connection sits idle before Config.Probe
// checks it as it is handed out.
const IdleProbeAfter = time.Second

// Conn is what a pool holds.
type Conn interface {
	Close(ctx context.Context) error
}

// Config is how a Pool opens, recycles and checks its connections, and how
// many it keeps.
type Config[C Conn] struct {
	// Connect opens a connection, AfterConnect included.
	Connect func(ctx context.Context) (C, error)
	// Recycle reports whether a connection given back can be handed to the
	// next caller, undoing what the last one left open. False closes it.
	Recycle func(c C) bool
	// Probe, if set, checks a connection idle for IdleProbeAfter or more as
	// it is handed out, without a round trip; an error closes it and the
	// next is tried.
	Probe func(c C) error
	// LeakTimeout and OnLeak report a connection held too long, as package
	// caduceus's PoolConfig does; zero reports none.
	LeakTimeout time.Duration
	OnLeak      func(leak.Report)

	// Limits are already defaulted and validated.
	Limits
}

// Pool is a pool of connections, safe for concurrent use.
//
// A connection is opened only by a caller holding a slot and finding none
// idle, and is put back idle before its slot is freed, so no more than
// MaxConns are ever open.
type Pool[C Conn] struct {
	config Config[C]
	slots  chan struct{}

	mu     sync.Mutex
	idle   []*Member[C]
	closed bool
	done   chan struct{}
	wg     sync.WaitGroup

	stat  counters
	leaks *leak.Tracker
}

// Member is one of a Pool's connections, with when it was opened and when it
// was last given back.
type Member[C Conn] struct {
	Conn     C
	born     time.Time
	returned time.Time
}

// New makes a pool. It opens nothing itself; MinConns are opened in the
// background.
func New[C Conn](config Config[C]) *Pool[C] {
	p := &Pool[C]{config: config, slots: make(chan struct{}, config.MaxConns), done: make(chan struct{})}
	p.leaks = leak.New(config.LeakTimeout, config.OnLeak)
	p.wg.Add(1)
	go p.maintain()
	return p
}

// Acquire takes a slot and a connection: an idle one that is still sound, or
// a new one. wait wraps the context's error when the wait for a slot ends
// with it.
func (p *Pool[C]) Acquire(ctx context.Context, wait func(error) error) (*Member[C], error) {
	start := time.Now()
	waited, err := p.slot(ctx, wait)
	if err != nil {
		if !errors.Is(err, ErrClosed) {
			p.stat.canceled.Add(1)
		}
		return nil, err
	}
	// A slot had at once is had at start, which saves reading the clock
	// again on the hot path.
	now := start
	if waited {
		now = time.Now()
	}
	if m, ok := p.takeIdle(now); ok {
		p.stat.acquired(start)
		p.leaks.Take(m)
		return m, nil
	}
	m, err := p.connectHolding(ctx)
	if err != nil {
		return nil, err
	}
	p.stat.acquired(start)
	p.leaks.Take(m)
	return m, nil
}

// connectHolding is connect for a caller holding a slot, which it frees if
// the connect fails, a panic in Config.Connect included: a slot kept by a
// panic that the program recovers from is never freed, and a pool that loses
// MaxConns of them leaves every Acquire waiting.
func (p *Pool[C]) connectHolding(ctx context.Context) (m *Member[C], err error) {
	defer func() {
		if m == nil {
			<-p.slots
		}
	}()
	return p.connect(ctx)
}

// ReleaseUnless releases m unless *held says that what was opened on it has
// taken over its release. Deferred right after Acquire, it gives back the
// connection of a call that failed or panicked before handing it on.
func (p *Pool[C]) ReleaseUnless(m *Member[C], held *bool) {
	if !*held {
		p.Release(m)
	}
}

// Release gives m back, kept if it is sound and closed otherwise, and frees
// its slot. It must be called once for each Acquire, unless Hijack was.
func (p *Pool[C]) Release(m *Member[C]) {
	defer func() { <-p.slots }()
	p.leaks.Give(m)
	p.stat.inUse.Add(-1)
	now := time.Now()
	if (p.config.MaxConnLifetime > 0 && now.Sub(m.born) >= p.config.MaxConnLifetime) || !p.config.Recycle(m.Conn) {
		p.destroy(m)
		return
	}
	m.returned = now
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		p.destroy(m)
		return
	}
	p.idle = append(p.idle, m)
	p.mu.Unlock()
}

// ReleaseOnce returns a function that releases m the first time it is called
// and does nothing after.
func (p *Pool[C]) ReleaseOnce(m *Member[C]) func() {
	var done atomic.Bool
	return func() {
		if done.CompareAndSwap(false, true) {
			p.Release(m)
		}
	}
}

// Hijack takes m out of the pool for good, in place of Release: closing it is
// then the caller's.
func (p *Pool[C]) Hijack(m *Member[C]) C {
	p.leaks.Give(m)
	p.stat.inUse.Add(-1)
	p.stat.total.Add(-1)
	<-p.slots
	return m.Conn
}

// Close closes the idle connections and stops the health check. Connections
// in use are closed as they are given back.
func (p *Pool[C]) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	idle := p.idle
	p.idle = nil
	close(p.done)
	p.mu.Unlock()
	for _, m := range idle {
		p.destroy(m)
	}
	p.wg.Wait()
	p.leaks.Close()
}

// takeIdle takes the most recently returned idle connection that is still
// sound, closing those that are not.
func (p *Pool[C]) takeIdle(now time.Time) (*Member[C], bool) {
	for {
		p.mu.Lock()
		n := len(p.idle)
		if p.closed || n == 0 {
			p.mu.Unlock()
			return nil, false
		}
		m := p.idle[n-1]
		p.idle[n-1] = nil
		p.idle = p.idle[:n-1]
		p.mu.Unlock()
		// A connection back less than IdleProbeAfter ago is taken on trust,
		// which keeps a busy pool's hot path free of the probe.
		if p.stale(m, now) || (p.config.Probe != nil && now.Sub(m.returned) >= IdleProbeAfter && p.config.Probe(m.Conn) != nil) {
			p.destroy(m)
			continue
		}
		p.stat.inUse.Add(1)
		return m, true
	}
}

// slot waits for room for one more connection in use, and reports whether
// it had to wait.
func (p *Pool[C]) slot(ctx context.Context, wait func(error) error) (bool, error) {
	select {
	case <-p.done:
		return false, ErrClosed
	case p.slots <- struct{}{}:
		return false, nil
	default:
	}
	p.stat.empty.Add(1)
	select {
	case p.slots <- struct{}{}:
		return true, nil
	case <-ctx.Done():
		return true, wait(context.Cause(ctx))
	case <-p.done:
		return true, ErrClosed
	}
}

// connect opens a connection. The caller holds a slot for it.
func (p *Pool[C]) connect(ctx context.Context) (*Member[C], error) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	p.stat.constructing.Add(1)
	defer p.stat.constructing.Add(-1)
	conn, err := p.config.Connect(ctx)
	if err != nil {
		return nil, err
	}
	p.stat.total.Add(1)
	p.stat.newConns.Add(1)
	p.stat.inUse.Add(1)
	now := time.Now()
	return &Member[C]{Conn: conn, born: now, returned: now}, nil
}

func (p *Pool[C]) destroy(m *Member[C]) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = m.Conn.Close(ctx)
	p.stat.total.Add(-1)
}

// stale reports whether m has outlived the pool's limits at now.
func (p *Pool[C]) stale(m *Member[C], now time.Time) bool {
	c := p.config
	if c.MaxConnLifetime > 0 && now.Sub(m.born) >= c.MaxConnLifetime {
		p.stat.lifetimeDestroyed.Add(1)
		return true
	}
	if c.MaxConnIdleTime > 0 && now.Sub(m.returned) >= c.MaxConnIdleTime {
		p.stat.idleDestroyed.Add(1)
		return true
	}
	return false
}

// maintain closes stale idle connections and keeps MinConns open, every
// HealthCheckPeriod, until the pool closes.
func (p *Pool[C]) maintain() {
	defer p.wg.Done()
	p.topUp()
	if p.config.HealthCheckPeriod <= 0 {
		return
	}
	t := time.NewTicker(p.config.HealthCheckPeriod)
	defer t.Stop()
	for {
		select {
		case <-p.done:
			return
		case <-t.C:
			p.reap()
			p.topUp()
		}
	}
}

// reap closes the idle connections past their lifetime or idle time.
func (p *Pool[C]) reap() {
	now := time.Now()
	p.mu.Lock()
	var stale []*Member[C]
	kept := p.idle[:0]
	for _, m := range p.idle {
		if p.stale(m, now) {
			stale = append(stale, m)
		} else {
			kept = append(kept, m)
		}
	}
	clear(p.idle[len(kept):])
	p.idle = kept
	p.mu.Unlock()
	for _, m := range stale {
		p.destroy(m)
	}
}

// topUp opens connections until MinConns are open, without waiting for a
// slot: a pool in full use has enough.
func (p *Pool[C]) topUp() {
	for p.stat.total.Load()+p.stat.constructing.Load() < int64(p.config.MinConns) {
		select {
		case p.slots <- struct{}{}:
		default:
			return
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			select {
			case <-p.done:
				cancel()
			case <-ctx.Done():
			}
		}()
		m, err := p.connect(ctx)
		cancel()
		if err != nil {
			<-p.slots
			return
		}
		p.Release(m)
		if p.idleCount() == 0 {
			return
		}
	}
}

func (p *Pool[C]) idleCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle)
}
