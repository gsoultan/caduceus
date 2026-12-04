// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package connpool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fake struct {
	id     int64
	closed atomic.Bool
	dirty  bool
	broken bool
}

func (f *fake) Close(context.Context) error { f.closed.Store(true); return nil }

type harness struct {
	opened atomic.Int64
	pool   *Pool[*fake]
}

func newHarness(t *testing.T, tweak func(*Config[*fake])) *harness {
	t.Helper()
	h := &harness{}
	c := Config[*fake]{
		Connect: func(ctx context.Context) (*fake, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return &fake{id: h.opened.Add(1)}, nil
		},
		Recycle: func(f *fake) bool { return !f.dirty },
		Probe:   func(f *fake) error { return map[bool]error{true: errors.New("broken")}[f.broken] },
		Limits:  Limits{MaxConns: 2, HealthCheckPeriod: -1},
	}
	if tweak != nil {
		tweak(&c)
	}
	h.pool = New(c)
	t.Cleanup(h.pool.Close)
	return h
}

func wrap(err error) error { return err }

// TestReuse proves a connection given back is the next one handed out, and
// that none is opened for it.
func TestReuse(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	m, err := h.pool.Acquire(ctx, wrap)
	if err != nil {
		t.Fatal(err)
	}
	first := m.Conn
	h.pool.Release(m)
	m, err = h.pool.Acquire(ctx, wrap)
	if err != nil {
		t.Fatal(err)
	}
	if m.Conn != first || h.opened.Load() != 1 {
		t.Fatalf("got conn %d after %d opened, want the first back", m.Conn.id, h.opened.Load())
	}
	h.pool.Release(m)
	if s := h.pool.Stat(); s.TotalConns() != 1 || s.IdleConns() != 1 || s.AcquireCount() != 2 || s.NewConnsCount() != 1 {
		t.Fatalf("stat = %+v", *s)
	}
}

// TestMaxConnsBounds proves a third caller of a pool of two waits until one
// is given back, and gives up with its context.
func TestMaxConnsBounds(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	a, _ := h.pool.Acquire(ctx, wrap)
	b, _ := h.pool.Acquire(ctx, wrap)
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	sentinel := errors.New("waited")
	if _, err := h.pool.Acquire(short, func(error) error { return sentinel }); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want the wrapped wait error", err)
	}
	got := make(chan *Member[*fake])
	go func() {
		m, _ := h.pool.Acquire(ctx, wrap)
		got <- m
	}()
	time.Sleep(10 * time.Millisecond)
	h.pool.Release(a)
	m := <-got
	if m.Conn != a.Conn {
		t.Fatalf("waiter got conn %d, want %d", m.Conn.id, a.Conn.id)
	}
	h.pool.Release(m)
	h.pool.Release(b)
	if s := h.pool.Stat(); s.EmptyAcquireCount() != 2 || s.CanceledAcquireCount() != 1 || h.opened.Load() != 2 {
		t.Fatalf("stat = %+v, opened %d", *s, h.opened.Load())
	}
}

// TestRecycleRefusedCloses proves a connection Recycle refuses is closed, and
// the next caller gets a fresh one.
func TestRecycleRefusedCloses(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	m, _ := h.pool.Acquire(ctx, wrap)
	m.Conn.dirty = true
	h.pool.Release(m)
	if !m.Conn.closed.Load() {
		t.Fatal("a refused connection was kept")
	}
	n, _ := h.pool.Acquire(ctx, wrap)
	if n.Conn == m.Conn {
		t.Fatal("a refused connection was handed out again")
	}
	h.pool.Release(n)
}

// TestProbeAfterIdle proves a connection idle past IdleProbeAfter that the
// probe fails is closed in place of being handed out.
func TestProbeAfterIdle(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	m, _ := h.pool.Acquire(ctx, wrap)
	h.pool.Release(m)
	m.Conn.broken = true
	m.returned = time.Now().Add(-2 * IdleProbeAfter)
	n, _ := h.pool.Acquire(ctx, wrap)
	if n.Conn == m.Conn || !m.Conn.closed.Load() {
		t.Fatal("a connection the probe failed was handed out")
	}
	h.pool.Release(n)
}

// TestLifetime proves a connection past MaxConnLifetime is closed when given
// back, and when found idle.
func TestLifetime(t *testing.T) {
	h := newHarness(t, func(c *Config[*fake]) { c.MaxConnLifetime = time.Hour })
	ctx := context.Background()
	m, _ := h.pool.Acquire(ctx, wrap)
	m.born = time.Now().Add(-2 * time.Hour)
	h.pool.Release(m)
	if !m.Conn.closed.Load() {
		t.Fatal("a connection past its lifetime was kept")
	}
	n, _ := h.pool.Acquire(ctx, wrap)
	h.pool.Release(n)
	n.born = time.Now().Add(-2 * time.Hour)
	o, _ := h.pool.Acquire(ctx, wrap)
	if o.Conn == n.Conn || !n.Conn.closed.Load() || h.pool.Stat().MaxLifetimeDestroyCount() != 1 {
		t.Fatal("an idle connection past its lifetime was handed out")
	}
	h.pool.Release(o)
}

// TestHijack proves a hijacked connection leaves the pool, freeing its slot,
// and is not closed by it.
func TestHijack(t *testing.T) {
	h := newHarness(t, func(c *Config[*fake]) { c.MaxConns = 1 })
	ctx := context.Background()
	m, _ := h.pool.Acquire(ctx, wrap)
	c := h.pool.Hijack(m)
	n, err := h.pool.Acquire(ctx, wrap)
	if err != nil {
		t.Fatal(err)
	}
	h.pool.Release(n)
	h.pool.Close()
	if c.closed.Load() {
		t.Fatal("the pool closed a hijacked connection")
	}
	if !n.Conn.closed.Load() {
		t.Fatal("Close left an idle connection open")
	}
}

// TestClosed proves Acquire after Close fails with ErrClosed, and a
// connection given back after Close is closed.
func TestClosed(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	m, _ := h.pool.Acquire(ctx, wrap)
	h.pool.Close()
	if _, err := h.pool.Acquire(ctx, wrap); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	h.pool.Release(m)
	if !m.Conn.closed.Load() {
		t.Fatal("a connection given back after Close was kept")
	}
}

// TestMinConns proves the pool opens MinConns in the background.
func TestMinConns(t *testing.T) {
	h := newHarness(t, func(c *Config[*fake]) { c.MinConns = 2 })
	deadline := time.Now().Add(2 * time.Second)
	for h.pool.Stat().IdleConns() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("idle = %d, want 2", h.pool.Stat().IdleConns())
		}
		time.Sleep(time.Millisecond)
	}
}

// TestConcurrent hammers the pool; run with -race.
func TestConcurrent(t *testing.T) {
	h := newHarness(t, func(c *Config[*fake]) { c.MaxConns = 3 })
	ctx := context.Background()
	var inUse, peak atomic.Int64
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				m, err := h.pool.Acquire(ctx, wrap)
				if err != nil {
					t.Error(err)
					return
				}
				n := inUse.Add(1)
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				inUse.Add(-1)
				release := h.pool.ReleaseOnce(m)
				release()
				release()
			}
		}()
	}
	wg.Wait()
	if peak.Load() > 3 || h.opened.Load() > 3 {
		t.Fatalf("peak %d in use, %d opened, want at most 3", peak.Load(), h.opened.Load())
	}
}

// TestLimits proves the defaults, the refusals and the settings read.
func TestLimits(t *testing.T) {
	d := Limits{HealthCheckPeriod: -1}.WithDefaults()
	if d.MaxConns < minDefaultMaxConns || d.MaxConnLifetime != DefaultMaxConnLifetime || d.MaxConnIdleTime != DefaultMaxConnIdleTime || d.HealthCheckPeriod != 0 {
		t.Fatalf("defaults = %+v", d)
	}
	if err := (Limits{MaxConns: 2, MinConns: 3}).Validate(); !errors.Is(err, ErrConfig) {
		t.Fatalf("MinConns past MaxConns: err = %v", err)
	}
	var l Limits
	for key, value := range map[string]string{"pool_max_conns": "7", "pool_min_conns": "1", "pool_max_conn_lifetime": "2h", "pool_max_conn_idle_time": "5m", "pool_health_check_period": "10s"} {
		if ok, err := l.Setting(key, value); !ok || err != nil {
			t.Fatalf("%s: ok %v, err %v", key, ok, err)
		}
	}
	if l != (Limits{MaxConns: 7, MinConns: 1, MaxConnLifetime: 2 * time.Hour, MaxConnIdleTime: 5 * time.Minute, HealthCheckPeriod: 10 * time.Second}) {
		t.Fatalf("read %+v", l)
	}
	for key, value := range map[string]string{"pool_max_conns": "0", "pool_min_conns": "-1", "pool_max_conn_lifetime": "soon"} {
		if ok, err := l.Setting(key, value); !ok || err == nil {
			t.Fatalf("%s=%s: ok %v, err %v, want refused", key, value, ok, err)
		}
	}
	if ok, err := l.Setting("database", "x"); ok || err != nil {
		t.Fatalf("an unrelated key: ok %v, err %v", ok, err)
	}
}

// TestPanicFreesSlot proves a Connect that panics, and a call that panics
// between Acquire and handing its connection on, each give their slot back:
// a pool that kept them would, after MaxConns recovered panics, leave every
// Acquire waiting for good.
func TestPanicFreesSlot(t *testing.T) {
	panicking := atomic.Bool{}
	h := newHarness(t, func(c *Config[*fake]) {
		connect := c.Connect
		c.Connect = func(ctx context.Context) (*fake, error) {
			if panicking.Load() {
				panic("connect")
			}
			return connect(ctx)
		}
	})
	ctx := context.Background()
	recovered := func(fn func()) {
		defer func() { _ = recover() }()
		fn()
	}

	panicking.Store(true)
	for range 3 {
		recovered(func() { _, _ = h.pool.Acquire(ctx, wrap) })
	}
	panicking.Store(false)
	for range 3 {
		recovered(func() {
			m, err := h.pool.Acquire(ctx, wrap)
			if err != nil {
				t.Fatal(err)
			}
			held := false
			defer h.pool.ReleaseUnless(m, &held)
			panic("between acquire and hand-off")
		})
	}

	wait, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	for range 2 {
		if _, err := h.pool.Acquire(wait, wrap); err != nil {
			t.Fatalf("Acquire() after recovered panics = %v, want a connection", err)
		}
	}
}
