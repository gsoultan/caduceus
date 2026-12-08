// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"
)

// deadlineConn records the deadlines set on it.
type deadlineConn struct {
	net.Conn
	mu        sync.Mutex
	deadlines []time.Time
}

func (c *deadlineConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadlines = append(c.deadlines, t)
	return nil
}

// TestWatcherLateInterruption checks that an interruption of one exchange
// that runs late, after the exchange finished, cannot reach the next one.
func TestWatcherLateInterruption(t *testing.T) {
	conn := &deadlineConn{}
	var w watcher
	first, cancel := context.WithCancel(context.Background())
	if err := w.start(first, conn); err != nil {
		t.Fatal(err)
	}
	stale := w.seq
	w.finish(conn)
	cancel()

	second, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	if err := w.start(second, conn); err != nil {
		t.Fatal(err)
	}
	// The first exchange's interruption, arriving now.
	w.interrupt(conn, stale)
	conn.mu.Lock()
	n := len(conn.deadlines)
	conn.mu.Unlock()
	if n != 0 {
		t.Fatalf("a stale interruption set the deadline of the next exchange: %v", conn.deadlines)
	}
	// The second exchange's own interruption still works.
	w.interrupt(conn, w.seq)
	if len(conn.deadlines) != 1 || !conn.deadlines[0].Equal(longAgo) {
		t.Fatalf("deadlines = %v", conn.deadlines)
	}
	w.finish(conn)
}
