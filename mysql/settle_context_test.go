// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"testing"
	"time"
)

// BeginFunc used to roll back under ctx with its cancellation stripped, and
// so with no deadline at all: a server that stopped answering held the caller
// for good.
func TestSettleContextBoundsAnEndedContext(t *testing.T) {
	live := t.Context()
	if got, cancel := settleContext(live); got != live {
		t.Fatal("a live context was replaced")
	} else {
		cancel()
	}

	ended, end := context.WithCancel(t.Context())
	end()
	got, cancel := settleContext(ended)
	defer cancel()
	if got.Err() != nil {
		t.Fatal("an ended context was kept")
	}
	deadline, ok := got.Deadline()
	if !ok || time.Until(deadline) > rollbackTimeout {
		t.Fatalf("the replacement has deadline %v, %v; want one within %v", deadline, ok, rollbackTimeout)
	}
}
