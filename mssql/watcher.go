// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"net"
	"sync"
	"time"
)

// watcher ties one exchange on a connection to its context: the context's
// deadline becomes the socket's, and cancelling the context interrupts the
// socket. An interrupted exchange leaves the connection mid-reply, so the
// connection is then closed rather than reused; see Conn.fail.
type watcher struct {
	ctx      context.Context
	stop     func() bool
	deadline bool

	// mu orders the interruption against finish, so that an interruption
	// that loses the race cannot set its deadline after finish cleared it.
	// seq counts the exchanges, so that the late interruption of one
	// cannot reach the next.
	mu     sync.Mutex
	active bool
	seq    uint64
}

// longAgo is a deadline already passed, which interrupts a blocked read.
var longAgo = time.Unix(1, 0)

func (w *watcher) start(ctx context.Context, conn net.Conn) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.ctx = ctx
	if d, ok := ctx.Deadline(); ok {
		w.deadline = true
		_ = conn.SetDeadline(d)
	}
	if ctx.Done() != nil {
		w.mu.Lock()
		w.seq++
		seq := w.seq
		w.active = true
		w.mu.Unlock()
		w.stop = context.AfterFunc(ctx, func() { w.interrupt(conn, seq) })
	}
	return nil
}

func (w *watcher) interrupt(conn net.Conn, seq uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.active && w.seq == seq {
		_ = conn.SetDeadline(longAgo)
	}
}

// disarm keeps an interruption that has not yet run from setting the socket's
// deadline. It leaves the context in place, so err still reports it.
func (w *watcher) disarm() {
	w.mu.Lock()
	w.active = false
	w.mu.Unlock()
}

// finish stops watching.
func (w *watcher) finish(conn net.Conn) {
	if w.stop != nil {
		if w.stop() {
			// The interruption will never run.
			w.mu.Lock()
			w.active = false
			w.mu.Unlock()
		} else {
			// It ran or is running: make it a no-op, then undo what it did.
			w.mu.Lock()
			w.active = false
			w.mu.Unlock()
			w.deadline = true
		}
		w.stop = nil
	}
	if w.deadline {
		w.deadline = false
		_ = conn.SetDeadline(time.Time{})
	}
	w.ctx = nil
}

// err is the context's error if the exchange is being watched and the context
// is done, or its deadline has passed.
func (w *watcher) err() error {
	if w.ctx == nil {
		return nil
	}
	if err := w.ctx.Err(); err != nil {
		return err
	}
	// The socket's deadline is the context's, and can pass a moment before
	// the context sees its own.
	if d, ok := w.ctx.Deadline(); ok && !time.Now().Before(d) {
		return context.DeadlineExceeded
	}
	return nil
}
