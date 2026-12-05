// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"strings"
	"testing"
	"time"
)

// Rows never closed keep their connection, and nothing said which call had
// taken it. With LeakTimeout the pool reports it, with the caller's stack.
func TestLivePoolReportsLeakedRows(t *testing.T) {
	reports := make(chan LeakReport, 4)
	pool := livePool(t, "", func(c *PoolConfig) {
		c.LeakTimeout = 50 * time.Millisecond
		c.OnLeak = func(r LeakReport) { reports <- r }
	})
	rows, err := pool.Query(t.Context(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rows.Close)
	select {
	case r := <-reports:
		if !strings.Contains(r.Stack, "TestLivePoolReportsLeakedRows") {
			t.Fatalf("the report's stack does not name the caller:\n%s", r.Stack)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the rows left open were not reported")
	}
}
