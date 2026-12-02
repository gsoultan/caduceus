// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"testing"
	"time"
)

// A replication stream is held back by a raised mark only while it runs fast.
// A live stream that trickles must never have a message wait on the timer, a
// backlog must keep the mark through the walsender's short stalls, and a pause
// must leave nothing of the backlog's pace behind it.
func TestEndlessStreamIsMarkedOnlyWhileFast(t *testing.T) {
	start := time.Unix(1_000_000, 0)
	t.Run("a trickle is never marked", func(t *testing.T) {
		w := watermark{endless: true}
		// 200 bytes every millisecond for ten seconds: 200 KB a second.
		for i := range 10000 {
			if w.fast(200, start.Add(time.Duration(i)*time.Millisecond)) {
				t.Fatalf("marked after %d messages of a 200 KB/s stream", i+1)
			}
		}
	})
	t.Run("a backlog is marked from its fourth MiB and stays marked", func(t *testing.T) {
		w := watermark{endless: true}
		at := start
		read := 0
		for ; !w.fast(64<<10, at); read += 64 << 10 {
			at = at.Add(time.Millisecond)
		}
		if read+64<<10 != watermarkAfter {
			t.Fatalf("marked after %d bytes, want %d", read+64<<10, watermarkAfter)
		}
		// Into the next window, and the one after: a fast stream stays fast,
		// though each window starts its count again.
		for range 3000 {
			at = at.Add(time.Millisecond)
			if !w.fast(64<<10, at) {
				t.Fatalf("a 64 MB/s stream unmarked at %v", at.Sub(start))
			}
		}
	})
	t.Run("a pause forgets the backlog", func(t *testing.T) {
		w := watermark{endless: true}
		at := start
		for !w.fast(64<<10, at) {
			at = at.Add(time.Millisecond)
		}
		at = at.Add(5 * time.Second)
		if w.fast(200, at) {
			t.Fatal("a message five seconds after a backlog was marked")
		}
		if w.fast(200, at.Add(endlessWindow+time.Millisecond)) {
			t.Fatal("a quiet window after the pause was marked")
		}
	})
	t.Run("an exchange that ends forgets the stream", func(t *testing.T) {
		w := watermark{endless: true, wasFast: true, received: watermarkAfter, began: start}
		w.settle()
		if w.endless || w.wasFast || w.received != 0 {
			t.Fatalf("after settle: endless %v, wasFast %v, received %d", w.endless, w.wasFast, w.received)
		}
	})
}
