// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"context"
	"errors"
	"testing"

	"github.com/gsoultan/caduceus/wire"
)

// A transaction whose context ran out used to stay open on the server. Commit
// marked the Tx settled before sending COMMIT, the send then failed on the
// dead context, and the deferred Rollback found a settled Tx and did nothing;
// Rollback on the same dead context failed before it was sent. Either way the
// connection's next statement ran inside the old transaction.
func TestDeadContextLeavesNoTransactionOpen(t *testing.T) {
	for _, end := range []string{"commit", "rollback"} {
		t.Run(end, func(t *testing.T) {
			c := liveConn(t, Options{})
			ctx, cancel := context.WithCancel(context.Background())
			tx, err := c.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, "SELECT 1"); err != nil {
				t.Fatal(err)
			}
			cancel() // the request's deadline passes
			if end == "commit" {
				if err := tx.Commit(ctx); !errors.Is(err, context.Canceled) {
					t.Fatalf("Commit on a dead context = %v, want context.Canceled", err)
				}
			}
			_ = tx.Rollback(ctx) // the deferred idiom, on the same dead context
			if got := c.TxStatus(); got != wire.TxIdle {
				t.Fatalf("after %s on a dead context the connection is in transaction status %q", end, got)
			}
		})
	}
}
