// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"errors"
	"testing"
)

// An error that makes the server roll the transaction back, as one does under
// XACT_ABORT or in a deadlock, used to leave the driver none the wiser. When
// it struck the transaction's first batch, the BEGIN that went with it was
// queued again, as if the batch had not run; when it struck a later one, the
// statements after it ran outside any transaction. Either way the rest of the
// work committed on its own, and Commit returned nil: half a transaction,
// reported as all of it.
func TestLiveServerAbortEndsTheTransaction(t *testing.T) {
	for name, abortFirst := range map[string]bool{"first batch": true, "later batch": false} {
		t.Run(name, func(t *testing.T) {
			c := connect(t)
			ctx := t.Context()
			exec(t, c, "CREATE TABLE #abort (id int PRIMARY KEY)")
			exec(t, c, "SET XACT_ABORT ON")
			tx, err := c.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !abortFirst {
				if _, err := tx.Exec(ctx, "INSERT INTO #abort VALUES (1)"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := tx.Exec(ctx, "INSERT INTO #abort VALUES (2); SELECT 1/0"); err == nil {
				t.Fatal("dividing by zero did not fail")
			}
			if _, err := tx.Exec(ctx, "INSERT INTO #abort VALUES (3)"); !errors.Is(err, ErrTxAborted) {
				t.Errorf("Exec after the abort = %v, want ErrTxAborted", err)
			}
			if err := tx.Commit(ctx); !errors.Is(err, ErrTxAborted) {
				t.Errorf("Commit = %v, want ErrTxAborted", err)
			}
			if err := tx.Rollback(ctx); err != nil {
				t.Errorf("Rollback after Commit = %v", err)
			}
			var n int
			if err := c.QueryRow(ctx, "SELECT COUNT(*) FROM #abort").Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n != 0 {
				t.Fatalf("%d rows of an aborted transaction were kept", n)
			}
			// The connection is fit for the next transaction.
			tx, err = c.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, "INSERT INTO #abort VALUES (4)"); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Rolling back an aborted transaction is what a deferred Rollback does, and
// must succeed without a round trip that could only fail.
func TestLiveRollbackAfterServerAbort(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	exec(t, c, "SET XACT_ABORT ON")
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = tx.Exec(ctx, "SELECT 1/0")
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback = %v", err)
	}
	if c.InTransaction() {
		t.Fatal("still in a transaction after Rollback")
	}
}
