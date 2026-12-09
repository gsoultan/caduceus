// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestLiveBusyCPUsDoNotStall keeps every P busy with goroutines that never
// block while a shared connection does round trips. The socket's raw reads
// once parked with sysmon asleep, and then nothing polled the network until
// sysmon's next deadline, up to a minute later.
func TestLiveBusyCPUsDoNotStall(t *testing.T) {
	c := liveClient(t, func(c *Config) { c.Multiplex = -1 })
	ctx := t.Context()
	var stop atomic.Bool
	var wg sync.WaitGroup
	var sink atomic.Int64
	for range 2 * runtime.GOMAXPROCS(0) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			x := 0
			for !stop.Load() {
				for i := range 1000 {
					x += i
				}
			}
			sink.Add(int64(x))
		}()
	}
	defer func() {
		stop.Store(true)
		wg.Wait()
	}()
	for i := range 200 {
		start := time.Now()
		if err := c.SetString(ctx, "caduceus:stall", strconv.Itoa(i), 0); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Fatalf("round trip %d took %v", i, d)
		}
	}
}
