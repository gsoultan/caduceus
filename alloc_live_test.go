// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"context"
	"strconv"
	"testing"
	"time"
)

// The steady-state paths allocate nothing of their own: once a statement is
// cached, a query read into Rows the caller reuses, an Exec and a CopyFrom
// into the same columns cost no allocation. What remains elsewhere is what
// is handed to the caller, a Row or a Tx, and the strings it scans into.

// reusedRows is a CopySource that can be read again, so a copy loop allocates
// no source of its own.
type reusedRows struct {
	rows [][]any
	next int
}

func (r *reusedRows) Next() bool             { r.next++; return r.next < len(r.rows) }
func (r *reusedRows) Values() ([]any, error) { return r.rows[r.next], nil }
func (r *reusedRows) Err() error             { return nil }

func allocTable(t *testing.T, conn *Conn) string {
	t.Helper()
	name := "caduceus_alloc_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	if _, err := conn.Exec(t.Context(), "CREATE TEMP TABLE "+name+" (id int8, note text)"); err != nil {
		t.Fatal(err)
	}
	return name
}

func TestLiveSteadyStateAllocatesNothing(t *testing.T) {
	conn := liveConn(t, Options{})
	ctx := context.Background()
	table := allocTable(t, conn)

	t.Run("QueryInto", func(t *testing.T) {
		var rows Rows
		var got int64
		args := []any{int64(41)}
		run := func() {
			if err := conn.QueryInto(ctx, &rows, "SELECT $1::int8 + 1", args...); err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				if err := rows.Scan(&got); err != nil {
					t.Fatal(err)
				}
			}
			rows.Close()
			if err := rows.Err(); err != nil || got != 42 {
				t.Fatalf("got %d, %v", got, err)
			}
		}
		run()
		if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
			t.Errorf("%v allocations per query, want 0", allocs)
		}
	})

	// A row wider than Rows keeps inline borrows the connection's buffer.
	t.Run("QueryInto wide", func(t *testing.T) {
		var rows Rows
		var got [8]int64
		const wide = "SELECT 1::int8, 2::int8, 3::int8, 4::int8, 5::int8, 6::int8, 7::int8, 8::int8"
		run := func() {
			if err := conn.QueryInto(ctx, &rows, wide); err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				if err := rows.Scan(&got[0], &got[1], &got[2], &got[3], &got[4], &got[5], &got[6], &got[7]); err != nil {
					t.Fatal(err)
				}
			}
			rows.Close()
			if err := rows.Err(); err != nil || got[7] != 8 {
				t.Fatalf("got %v, %v", got, err)
			}
		}
		run()
		if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
			t.Errorf("%v allocations per wide query, want 0", allocs)
		}
	})

	t.Run("Exec", func(t *testing.T) {
		args := []any{int64(1), "note"}
		insert := "INSERT INTO " + table + " VALUES ($1, $2)"
		run := func() {
			tag, err := conn.Exec(ctx, insert, args...)
			if err != nil || tag.RowsAffected() != 1 {
				t.Fatalf("Exec = %q, %v", tag, err)
			}
		}
		run()
		if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
			t.Errorf("%v allocations per Exec, want 0", allocs)
		}
	})

	t.Run("CopyFrom", func(t *testing.T) {
		source := &reusedRows{}
		for i := range 100 {
			source.rows = append(source.rows, []any{int64(i), "row"})
		}
		tableName := []string{table}
		columns := []string{"id", "note"}
		run := func() {
			source.next = -1
			n, err := conn.CopyFrom(ctx, tableName, columns, source)
			if err != nil || n != 100 {
				t.Fatalf("CopyFrom = %d, %v", n, err)
			}
		}
		run()
		if allocs := testing.AllocsPerRun(50, run); allocs != 0 {
			t.Errorf("%v allocations per CopyFrom, want 0", allocs)
		}
	})

	t.Run("SendBatch", func(t *testing.T) {
		queries := make([]Query, 10)
		for i := range queries {
			queries[i] = Query{SQL: "SELECT $1::int8 * 2", Arguments: []any{int64(i)}}
		}
		var got int64
		run := func() {
			results, err := conn.SendBatch(ctx, queries)
			if err != nil {
				t.Fatal(err)
			}
			for range queries {
				if err := results.QueryRow().Scan(&got); err != nil {
					t.Fatal(err)
				}
			}
			if err := results.Close(); err != nil {
				t.Fatal(err)
			}
		}
		run()
		// The BatchResults and one block holding every Row it hands out.
		if allocs := testing.AllocsPerRun(100, run); allocs > 2 {
			t.Errorf("%v allocations per batch of 10, want at most 2", allocs)
		}
	})
}

// The rendered text of the last CopyFrom is reused only for the same table
// and columns, even when the caller changes its own slices in place.
func TestLiveCopyTextFollowsTheTarget(t *testing.T) {
	conn := liveConn(t, Options{})
	ctx := context.Background()
	first, second := allocTable(t, conn), allocTable(t, conn)
	table := []string{first}
	columns := []string{"id", "note"}
	copyOne := func(values ...any) {
		t.Helper()
		if _, err := conn.CopyFrom(ctx, table, columns, CopyFromRows([][]any{values})); err != nil {
			t.Fatalf("CopyFrom(%v, %v) = %v", table, columns, err)
		}
	}
	copyOne(int64(1), "a")
	columns[0], columns[1] = "note", "id" // the same slice, edited
	copyOne("b", int64(2))
	table[0] = second
	columns = columns[:1]
	copyOne("c")
	var got string
	if err := conn.QueryRow(ctx, "SELECT string_agg(coalesce(id::text, '-') || note, ',' ORDER BY note) FROM "+first).Scan(&got); err != nil || got != "1a,2b" {
		t.Fatalf("%s holds %q, %v; want 1a,2b", first, got, err)
	}
	if err := conn.QueryRow(ctx, "SELECT string_agg(coalesce(id::text, '-') || note, ',') FROM "+second).Scan(&got); err != nil || got != "-c" {
		t.Fatalf("%s holds %q, %v; want -c", second, got, err)
	}
}
