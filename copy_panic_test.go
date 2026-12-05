// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"
)

// panickingSource yields rows until it has sent more than the COPY sends
// before it starts reading replies on a goroutine, then panics.
type panickingSource struct{ n int }

func (s *panickingSource) Next() bool { s.n++; return true }
func (s *panickingSource) Values() ([]any, error) {
	if s.n > 20_000 {
		panic("source failed")
	}
	return []any{s.n, strings.Repeat("x", 64)}, nil
}
func (s *panickingSource) Err() error { return nil }

// A CopySource that panicked once the COPY had started reading its replies
// left that goroutine running for good, and the connection busy with an
// unread result for every call after it.
func TestLiveCopySourcePanicLeavesNothingBehind(t *testing.T) {
	admin := liveConn(t, Options{})
	table := strings.Trim(liveTable(t, admin), `"`)
	conn := liveConn(t, Options{})

	before := runtime.NumGoroutine()
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the panic did not reach the caller")
			}
		}()
		_, _ = conn.CopyFrom(t.Context(), []string{table}, []string{"id", "note"}, &panickingSource{})
	}()

	if _, err := conn.Exec(t.Context(), "SELECT 1"); err == nil || errors.Is(err, ErrConnBusy) {
		t.Fatalf("Exec after the panic = %v, want the connection closed rather than busy", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Fatalf("%d goroutines before the COPY, %d after it", before, after)
	}
}
