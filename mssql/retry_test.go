// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// The message says which server, procedure and line raised it, so an error
// relayed from one of many servers can be traced to the one.
func TestErrorNamesWhereItCameFrom(t *testing.T) {
	e := &Error{Number: 1205, Class: 13, State: 51, ServerName: "SBY-SQL01", ProcName: "usp_upsert_do_detail", LineNo: 42, Message: "Transaction was deadlocked"}
	want := "mssql: error 1205, severity 13, state 51, server SBY-SQL01, procedure usp_upsert_do_detail, line 42: Transaction was deadlocked"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	bare := &Error{Number: 208, Class: 16, State: 1, Message: "Invalid object name 'x'."}
	if got := bare.Error(); got != "mssql: error 208, severity 16, state 1: Invalid object name 'x'." {
		t.Errorf("Error() without a server = %q", got)
	}
}

func TestIsRetryable(t *testing.T) {
	deadlock := &Error{Number: ErrNumDeadlock, Class: 13}
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"nil":               {nil, false},
		"deadlock":          {deadlock, true},
		"lock timeout":      {&Error{Number: ErrNumLockTimeout}, true},
		"snapshot conflict": {&Error{Number: ErrNumSnapshotConflict}, true},
		"azure busy":        {&Error{Number: 40501}, true},
		"duplicate key":     {&Error{Number: ErrNumDuplicateKey}, false},
		"wrapped":           {fmt.Errorf("upsert: %w", deadlock), true},
		"joined with abort": {errors.Join(ErrTxAborted, deadlock), true},
		"second of a reply": {joinErrors([]*Error{{Number: 3621}, deadlock}), true},
		"abort alone":       {ErrTxAborted, false},
		"not the server's":  {context.DeadlineExceeded, false},
	} {
		if got := IsRetryable(c.err); got != c.want {
			t.Errorf("%s: IsRetryable = %v, want %v", name, got, c.want)
		}
	}
}

func TestRetrierRetriesUntilItSucceeds(t *testing.T) {
	calls, seen := 0, 0
	r := Retrier{MaxBackoff: time.Millisecond, OnRetry: func(int, error) { seen++ }}
	err := r.run(t.Context(), func() error {
		calls++
		if calls < 3 {
			return &Error{Number: ErrNumDeadlock}
		}
		return nil
	})
	if err != nil || calls != 3 || seen != 2 {
		t.Errorf("err %v after %d calls and %d retries reported, want nil after 3 and 2", err, calls, seen)
	}
}

func TestRetrierLeavesOtherErrorsAlone(t *testing.T) {
	calls := 0
	dup := &Error{Number: ErrNumDuplicateKey}
	err := Retrier{MaxBackoff: time.Millisecond}.run(t.Context(), func() error { calls++; return dup })
	if err != dup || calls != 1 {
		t.Errorf("err %v after %d calls, want the duplicate key after 1", err, calls)
	}
}

func TestRetrierStopsAtTheLimit(t *testing.T) {
	calls := 0
	err := Retrier{MaxRetries: 2, MaxBackoff: time.Millisecond}.run(t.Context(), func() error {
		calls++
		return &Error{Number: ErrNumDeadlock}
	})
	var limit *RetryLimitError
	if !errors.As(err, &limit) || limit.Retries != 2 || calls != 3 || !IsRetryable(err) {
		t.Errorf("err %v after %d calls, want a RetryLimitError of 2 retries after 3", err, calls)
	}
	if !strings.Contains(err.Error(), "1205") {
		t.Errorf("the limit error %q hides the server's", err)
	}
	calls = 0
	if err := (Retrier{MaxRetries: -1}).run(t.Context(), func() error { calls++; return &Error{Number: ErrNumDeadlock} }); calls != 1 || err == nil {
		t.Errorf("MaxRetries -1: err %v after %d calls, want an error after 1", err, calls)
	}
}

func TestRetrierStopsWhenTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := Retrier{}.run(ctx, func() error { return &Error{Number: ErrNumDeadlock} })
	if !errors.Is(err, context.Canceled) || !IsRetryable(err) {
		t.Errorf("err = %v, want the deadlock joined with context.Canceled", err)
	}
}
