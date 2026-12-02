// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A context that ended mid-statement closed the socket and left it at that:
// the server ran the statement on, holding whatever locks it had taken, for
// as long as it took. The statement is now killed.
func TestLiveCancelKillsTheStatement(t *testing.T) {
	c := connect(t)
	watcher := connect(t)
	id := c.ConnectionID()
	short, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	_, err := c.Exec(short, "DO SLEEP(20)")
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Exec = %v, want DeadlineExceeded", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		var running int
		err := watcher.QueryRow(t.Context(), "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ? AND INFO LIKE 'DO SLEEP%'", id).Scan(&running)
		if err != nil {
			t.Fatal(err)
		}
		if running == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the statement still runs on the server 5 s after its context ended")
		}
		time.Sleep(100 * time.Millisecond)
	}
}
