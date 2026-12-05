// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package connpool

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/internal/leak"
)

// A connection never given back, as rows left open keep theirs, used to
// leave nothing behind to find it by but a pool that stopped handing any out.
// With LeakTimeout it is reported once, with the stack that took it; one
// given back in time is not.
func TestLeakTimeoutReportsAHeldConnection(t *testing.T) {
	reports := make(chan leak.Report, 4)
	h := newHarness(t, func(c *Config[*fake]) {
		c.LeakTimeout = 30 * time.Millisecond
		c.OnLeak = func(r leak.Report) { reports <- r }
	})
	returned, err := h.pool.Acquire(context.Background(), wrap)
	if err != nil {
		t.Fatal(err)
	}
	h.pool.Release(returned)
	if _, err := h.pool.Acquire(context.Background(), wrap); err != nil {
		t.Fatal(err)
	}

	select {
	case r := <-reports:
		if r.Held < 30*time.Millisecond || !strings.Contains(r.Stack, "TestLeakTimeoutReportsAHeldConnection") {
			t.Fatalf("report = %v held, stack\n%s\nwant this test's stack", r.Held, r.Stack)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the connection held was not reported")
	}
	select {
	case r := <-reports:
		t.Fatalf("a second report, after %v:\n%s", r.Held, r.Stack)
	case <-time.After(100 * time.Millisecond):
	}
}
