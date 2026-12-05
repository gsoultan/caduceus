// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package leak finds pool connections held for longer than a program meant
// to: rows never closed, a QueryRow never scanned, a transaction never
// settled. It is what package caduceus's and connpool's LeakTimeout run.
package leak

import (
	"log/slog"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Report is one connection held past the timeout.
type Report struct {
	// Held is how long the connection had been held when it was found.
	Held time.Duration
	// Stack is the call stack that took it from the pool, one frame a line.
	Stack string
}

// stackDepth is how many frames of the taking call are kept.
const stackDepth = 32

// Tracker watches the connections taken from one pool. A nil Tracker, which
// New returns for no timeout, does nothing, so a pool without one pays a nil
// check per acquire and release.
type Tracker struct {
	timeout time.Duration
	report  func(Report)

	mu   sync.Mutex
	held map[any]*hold
	done chan struct{}
	wg   sync.WaitGroup
}

type hold struct {
	since    time.Time
	pcs      []uintptr
	reported bool
}

// New starts a Tracker that reports, once each, the connections held longer
// than timeout, to report, or as a warning to log/slog's default logger if
// report is nil. It returns nil for a timeout that is not positive.
func New(timeout time.Duration, report func(Report)) *Tracker {
	if timeout <= 0 {
		return nil
	}
	if report == nil {
		report = logReport
	}
	t := &Tracker{timeout: timeout, report: report, held: map[any]*hold{}, done: make(chan struct{})}
	t.wg.Add(1)
	go t.watch()
	return t
}

// Take records key, a connection, as taken now by the caller of the caller
// of Take.
func (t *Tracker) Take(key any) {
	if t == nil {
		return
	}
	pcs := make([]uintptr, stackDepth)
	pcs = pcs[:runtime.Callers(3, pcs)]
	t.mu.Lock()
	t.held[key] = &hold{since: time.Now(), pcs: pcs}
	t.mu.Unlock()
}

// Give records key as given back.
func (t *Tracker) Give(key any) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.held, key)
	t.mu.Unlock()
}

// Close stops the Tracker.
func (t *Tracker) Close() {
	if t == nil {
		return
	}
	close(t.done)
	t.wg.Wait()
}

func (t *Tracker) watch() {
	defer t.wg.Done()
	tick := time.NewTicker(max(t.timeout/4, 10*time.Millisecond))
	defer tick.Stop()
	for {
		select {
		case <-t.done:
			return
		case now := <-tick.C:
			for _, r := range t.overdue(now) {
				t.report(r)
			}
		}
	}
}

// overdue marks and returns the holds past the timeout not yet reported.
func (t *Tracker) overdue(now time.Time) []Report {
	t.mu.Lock()
	defer t.mu.Unlock()
	var found []Report
	for _, h := range t.held {
		if held := now.Sub(h.since); !h.reported && held >= t.timeout {
			h.reported = true
			found = append(found, Report{Held: held, Stack: stack(h.pcs)})
		}
	}
	return found
}

func stack(pcs []uintptr) string {
	var b strings.Builder
	frames := runtime.CallersFrames(pcs)
	for {
		frame, more := frames.Next()
		b.WriteString(frame.Function)
		b.WriteString("\n\t")
		b.WriteString(frame.File)
		b.WriteByte(':')
		b.WriteString(strconv.Itoa(frame.Line))
		b.WriteByte('\n')
		if !more {
			return b.String()
		}
	}
}

func logReport(r Report) {
	slog.Warn("a pool connection has been held longer than LeakTimeout: rows not closed, a QueryRow not scanned, or a transaction not committed or rolled back",
		"held", r.Held, "taken_at", r.Stack)
}
