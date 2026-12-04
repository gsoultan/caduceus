// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"context"
	"database/sql/driver"
	"testing"
	"time"
)

// panicValuer panics when it is encoded, as a Valuer with a bug does.
type panicValuer struct{}

func (panicValuer) Value() (driver.Value, error) { panic("Valuer") }

// panicTracer panics as each query ends.
type panicTracer struct{}

func (panicTracer) TraceQueryStart(ctx context.Context, _ *Conn, _ TraceQueryStartData) context.Context {
	return ctx
}
func (panicTracer) TraceQueryEnd(context.Context, *Conn, TraceQueryEndData) { panic("tracer") }

// TestLivePoolPanicsGiveConnectionsBack proves a panic between taking a
// connection and handing it on, in an argument, in AfterConnect or in a
// tracer, gives the connection back. A pool that kept them, after MaxConns
// panics the program recovered from, left every Acquire waiting.
func TestLivePoolPanicsGiveConnectionsBack(t *testing.T) {
	recovered := func(fn func()) {
		defer func() { _ = recover() }()
		fn()
	}
	// Every wait is bounded, so a pool that lost its connections fails the
	// test rather than hanging it.
	short := func(t *testing.T) context.Context {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		t.Cleanup(cancel)
		return ctx
	}
	usable := func(t *testing.T, pool *Pool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if _, err := pool.Exec(ctx, "SELECT 1"); err != nil {
			t.Fatalf("Exec() after recovered panics = %v", err)
		}
	}

	t.Run("arguments", func(t *testing.T) {
		pool := livePool(t, "", func(c *PoolConfig) { c.MaxConns = 2 })
		ctx := short(t)
		for range 3 {
			recovered(func() { _, _ = pool.Query(ctx, "SELECT $1::text", panicValuer{}) })
			recovered(func() { pool.QueryRow(ctx, "SELECT $1::text", panicValuer{}).Close() })
			recovered(func() {
				_, _ = pool.SendBatch(ctx, []Query{{SQL: "SELECT $1::text", Arguments: []any{panicValuer{}}}})
			})
		}
		usable(t, pool)
	})

	t.Run("AfterConnect", func(t *testing.T) {
		fail := true
		pool := livePool(t, "", func(c *PoolConfig) {
			c.MaxConns = 2
			c.AfterConnect = func(context.Context, *Conn) error {
				if fail {
					panic("AfterConnect")
				}
				return nil
			}
		})
		for range 3 {
			recovered(func() { _ = pool.Ping(short(t)) })
		}
		fail = false
		usable(t, pool)
		if total := pool.Stat().TotalConns(); total > 2 {
			t.Errorf("TotalConns() = %d after AfterConnect panics, want at most 2", total)
		}
	})

	t.Run("tracer", func(t *testing.T) {
		pool := livePool(t, "", func(c *PoolConfig) {
			c.MaxConns = 2
			c.Options.Tracer = panicTracer{}
		})
		for range 3 {
			recovered(func() {
				rows, err := pool.Query(short(t), "SELECT 1")
				if err == nil {
					rows.Close()
				}
			})
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		conns := make([]*PoolConn, 0, 2)
		for range 2 {
			c, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatalf("Acquire() after a tracer's panics = %v", err)
			}
			conns = append(conns, c)
		}
		for _, c := range conns {
			c.Release()
		}
	})

	t.Run("Batch callback", func(t *testing.T) {
		pool := livePool(t, "", func(c *PoolConfig) { c.MaxConns = 1 })
		for range 2 {
			recovered(func() {
				var b Batch
				b.Queue("SELECT 1").QueryRow(func(row *Row) error { panic("callback") })
				_ = b.Run(short(t), pool)
			})
		}
		usable(t, pool)
	})
}
