// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Two transactions that lock the same two rows in opposite orders deadlock,
// and the server rolls one back with error 1205. Run through RetryTx, the
// victim runs again once the other has finished, and both commit.
func TestLiveRetryTxSurvivesADeadlock(t *testing.T) {
	a, b := connect(t), connect(t)
	ctx := t.Context()
	exec(t, a, "IF OBJECT_ID('retry_deadlock') IS NOT NULL DROP TABLE retry_deadlock")
	exec(t, a, "CREATE TABLE retry_deadlock (id int PRIMARY KEY, n int NOT NULL)")
	t.Cleanup(func() { _, _ = a.Exec(t.Context(), "DROP TABLE retry_deadlock") })
	exec(t, a, "INSERT INTO retry_deadlock VALUES (1, 0), (2, 0)")

	// Each first attempt locks its first row, then waits for the other to
	// lock its own before going for the second: a deadlock every time.
	var ready sync.WaitGroup
	ready.Add(2)
	var retries atomic.Int32
	r := Retrier{MaxBackoff: 200 * time.Millisecond, OnRetry: func(_ int, err error) {
		if !IsRetryable(err) {
			t.Errorf("OnRetry with %v", err)
		}
		retries.Add(1)
	}}
	run := func(c *Conn, first, second int) error {
		attempt := 0
		return r.RunTx(ctx, c, TxOptions{}, func(tx *Tx) error {
			attempt++
			if _, err := tx.Exec(ctx, "UPDATE retry_deadlock SET n = n + 1 WHERE id = @p1", first); err != nil {
				return err
			}
			if attempt == 1 {
				ready.Done()
				ready.Wait()
			}
			_, err := tx.Exec(ctx, "UPDATE retry_deadlock SET n = n + 1 WHERE id = @p1", second)
			return err
		})
	}
	errs := make(chan error, 2)
	go func() { errs <- run(a, 1, 2) }()
	go func() { errs <- run(b, 2, 1) }()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("RunTx = %v", err)
		}
	}
	if retries.Load() == 0 {
		t.Error("no transaction was retried: the deadlock did not happen")
	}
	var n1, n2 int
	if err := a.QueryRow(ctx, "SELECT (SELECT n FROM retry_deadlock WHERE id = 1), (SELECT n FROM retry_deadlock WHERE id = 2)").Scan(&n1, &n2); err != nil {
		t.Fatal(err)
	}
	if n1 != 2 || n2 != 2 {
		t.Errorf("rows = %d, %d, want 2, 2: each transaction applied exactly once", n1, n2)
	}
}
