// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"os"
	"slices"
	"testing"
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
