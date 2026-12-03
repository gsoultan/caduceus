// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package connpool

import (
	"sync/atomic"
	"time"
)

// counters are a Pool's running counts, read by Stat.
type counters struct {
	total        atomic.Int64
	inUse        atomic.Int64
	constructing atomic.Int64

	acquires          atomic.Int64
	acquireNanos      atomic.Int64
	empty             atomic.Int64
	canceled          atomic.Int64
	newConns          atomic.Int64
	lifetimeDestroyed atomic.Int64
	idleDestroyed     atomic.Int64
}

func (c *counters) acquired(start time.Time) {
	c.acquires.Add(1)
	c.acquireNanos.Add(int64(time.Since(start)))
}

// Stat is a snapshot of a Pool, with the methods pgxpool's Stat had.
type Stat struct {
	maxConns          int32
	totalConns        int32
	acquiredConns     int32
	constructingConns int32
	acquireCount      int64
	acquireDuration   time.Duration
	emptyAcquireCount int64
	canceledAcquires  int64
	newConnsCount     int64
	lifetimeDestroyed int64
	idleDestroyed     int64
}

// Stat returns a snapshot of the pool's connections and counters.
func (p *Pool[C]) Stat() *Stat {
	c := &p.stat
	return &Stat{
		maxConns:          p.config.MaxConns,
		totalConns:        int32(c.total.Load()),
		acquiredConns:     int32(c.inUse.Load()),
		constructingConns: int32(c.constructing.Load()),
		acquireCount:      c.acquires.Load(),
		acquireDuration:   time.Duration(c.acquireNanos.Load()),
		emptyAcquireCount: c.empty.Load(),
		canceledAcquires:  c.canceled.Load(),
		newConnsCount:     c.newConns.Load(),
		lifetimeDestroyed: c.lifetimeDestroyed.Load(),
		idleDestroyed:     c.idleDestroyed.Load(),
	}
}

// MaxConns is the most connections the pool opens at once.
func (s *Stat) MaxConns() int32 { return s.maxConns }

// TotalConns is the connections open, in use or idle.
func (s *Stat) TotalConns() int32 { return s.totalConns }

// AcquiredConns is the connections in use.
func (s *Stat) AcquiredConns() int32 { return s.acquiredConns }

// IdleConns is the connections open and not in use.
func (s *Stat) IdleConns() int32 { return max(0, s.totalConns-s.acquiredConns) }

// ConstructingConns is the connections being opened.
func (s *Stat) ConstructingConns() int32 { return s.constructingConns }

// AcquireCount is how many connections have been taken from the pool.
func (s *Stat) AcquireCount() int64 { return s.acquireCount }

// AcquireDuration is the time all of them took to take.
func (s *Stat) AcquireDuration() time.Duration { return s.acquireDuration }

// EmptyAcquireCount is how many takes had to wait for a connection to be
// given back, every one being in use.
func (s *Stat) EmptyAcquireCount() int64 { return s.emptyAcquireCount }

// CanceledAcquireCount is how many takes ended with their context.
func (s *Stat) CanceledAcquireCount() int64 { return s.canceledAcquires }

// NewConnsCount is how many connections the pool has opened.
func (s *Stat) NewConnsCount() int64 { return s.newConnsCount }

// MaxLifetimeDestroyCount is how many were closed for MaxConnLifetime.
func (s *Stat) MaxLifetimeDestroyCount() int64 { return s.lifetimeDestroyed }

// MaxIdleDestroyCount is how many were closed for MaxConnIdleTime.
func (s *Stat) MaxIdleDestroyCount() int64 { return s.idleDestroyed }
