// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"errors"
	"net"
	"time"
)

// Trace is what a node recorded of a statement run WithTracing.
type Trace struct {
	ID          UUID
	Coordinator net.IP
	Request     string
	Parameters  map[string]string
	StartedAt   time.Time
	Duration    time.Duration
	Events      []TraceEvent
}

// TraceEvent is one step of a trace.
type TraceEvent struct {
	Time     time.Time
	Source   net.IP
	Activity string
	Thread   string
	// Elapsed is the time since the request reached Source.
	Elapsed time.Duration
}

// ErrTraceNotReady is Trace's error when the trace is not yet written in
// full after the wait.
var ErrTraceNotReady = errors.New("cassandra: trace not yet complete")

// Trace reads a trace from system_traces. Nodes write traces as they go,
// so Trace waits, until ctx ends, for the coordinator to record the
// request's end.
func (s *Session) Trace(ctx context.Context, id UUID) (*Trace, error) {
	wait := 10 * time.Millisecond
	for {
		t, done, err := s.readTrace(ctx, id)
		if err != nil || done {
			return t, err
		}
		select {
		case <-ctx.Done():
			return t, ErrTraceNotReady
		case <-time.After(wait):
		}
		wait = min(2*wait, 500*time.Millisecond)
	}
}

func (s *Session) readTrace(ctx context.Context, id UUID) (*Trace, bool, error) {
	t := &Trace{ID: id}
	var duration *int32
	var params map[string]string
	err := s.QueryRow(ctx, "SELECT coordinator, request, parameters, started_at, duration FROM system_traces.sessions WHERE session_id = ?", id, WithConsistency(One)).
		Scan(&t.Coordinator, &t.Request, &params, &t.StartedAt, &duration)
	if errors.Is(err, ErrNotFound) {
		return t, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	t.Parameters = params
	if duration == nil {
		return t, false, nil
	}
	t.Duration = time.Duration(*duration) * time.Microsecond
	it := s.Query(ctx, "SELECT event_id, source, activity, thread, source_elapsed FROM system_traces.events WHERE session_id = ?", id, WithConsistency(One))
	for it.Next() {
		var e TraceEvent
		var eventID UUID
		var elapsed *int32
		if err := it.Scan(&eventID, &e.Source, &e.Activity, &e.Thread, &elapsed); err != nil {
			it.Close()
			return nil, false, err
		}
		e.Time = eventID.Time()
		if elapsed != nil {
			e.Elapsed = time.Duration(*elapsed) * time.Microsecond
		}
		t.Events = append(t.Events, e)
	}
	if err := it.Close(); err != nil {
		return nil, false, err
	}
	return t, true, nil
}
