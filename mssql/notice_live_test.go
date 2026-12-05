// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"
)

// A batch's PRINT and low-severity RAISERROR used to be read and dropped, so
// a console showing a batch's messages had nothing to show; and the rows a
// batch changed were known to Exec only, not to a Query that also returned a
// result.
func TestLiveNoticesAndRowsAffected(t *testing.T) {
	url := os.Getenv("MSSQL_URL")
	if url == "" {
		t.Skip("MSSQL_URL not set")
	}
	config, err := ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	config.OnNotice = func(e *Error) { got = append(got, e.Message) }
	c, err := ConnectConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	if len(got) != 0 {
		t.Fatalf("the login's messages were passed on: %q", got)
	}

	exec(t, c, "CREATE TABLE #n (id int)")
	rows, err := c.Query(t.Context(), `PRINT 'first'
INSERT INTO #n VALUES (1), (2), (3)
SELECT id FROM #n ORDER BY id
RAISERROR('second', 10, 1)
UPDATE #n SET id = id + 10 WHERE id > 1
DELETE FROM #n WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("read %d rows, want 3", n)
	}
	if a := rows.RowsAffected(); a != 3+2+1 {
		t.Fatalf("rows affected %d, want 6: the SELECT's 3 rows are not changes", a)
	}
	if !slices.Equal(got, []string{"first", "second"}) {
		t.Fatalf("notices %q, want first and second", got)
	}
}

// A batch that returns no result still reports the rows it changed.
func TestLiveRowsAffectedWithoutResult(t *testing.T) {
	c := connect(t)
	exec(t, c, "CREATE TABLE #a (id int)")
	rows, err := c.Query(t.Context(), "INSERT INTO #a VALUES (1), (2)\nUPDATE #a SET id = 3")
	if err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	if a := rows.RowsAffected(); a != 4 {
		t.Fatalf("rows affected %d, want 4", a)
	}
}

// Stopping a statement used to mean ending its context, which closes the
// connection and with it the session's open transaction. Cancel stops the
// batch and keeps both.
func TestLiveCancelKeepsTheConnection(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	if c.Cancel() {
		t.Fatal("Cancel found a request on an idle connection")
	}
	exec(t, c, "CREATE TABLE #k (id int)")
	exec(t, c, "BEGIN TRANSACTION")
	exec(t, c, "INSERT INTO #k VALUES (1)")
	go func() {
		time.Sleep(300 * time.Millisecond)
		c.Cancel()
	}()
	start := time.Now()
	rows, err := c.Query(ctx, "SELECT 1 AS a\nWAITFOR DELAY '00:00:20'\nSELECT 2 AS b")
	if err == nil {
		for rows.NextResultSet() {
			for rows.Next() {
			}
		}
		err = rows.Close()
	}
	if !errors.Is(err, ErrCanceled) {
		t.Fatalf("got %v, want ErrCanceled", err)
	}
	if time.Since(start) > 10*time.Second {
		t.Fatalf("the cancel took %v", time.Since(start))
	}
	if c.IsClosed() {
		t.Fatal("the connection was closed")
	}
	var n, open int
	if err := c.QueryRow(ctx, "SELECT COUNT(*), @@TRANCOUNT FROM #k").Scan(&n, &open); err != nil {
		t.Fatal(err)
	}
	if n != 1 || open != 1 {
		t.Fatalf("rows %d and transactions %d after the cancel, want 1 and 1", n, open)
	}
	exec(t, c, "ROLLBACK TRANSACTION")
}
