// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"testing"
	"time"
)

// The live tests run against the coordinator TRINO_URL names, such as
// http://test@127.0.0.1:8080, and are skipped without it. They use the
// built-in tpch and memory catalogs.
func liveClient(t *testing.T) *Client {
	t.Helper()
	u := os.Getenv("TRINO_URL")
	if u == "" {
		t.Skip("TRINO_URL not set")
	}
	c, err := Connect(t.Context(), u)
	if err != nil {
		t.Fatalf("Connect = %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestLiveTypes(t *testing.T) {
	c := liveClient(t)
	rows, err := c.Query(t.Context(), `SELECT
		true, TINYINT '1', SMALLINT '2', 3, BIGINT '9007199254740993',
		REAL '1.5', DOUBLE '2.25', nan(), infinity(),
		DECIMAL '12345678901234567890.123', 'héllo', CHAR 'ab', X'00ff',
		DATE '2026-03-04', TIMESTAMP '2026-03-04 05:06:07.123456789',
		TIMESTAMP '2026-03-04 05:06:07.123 America/New_York',
		TIMESTAMP '2026-03-04 05:06:07 +05:30',
		ARRAY[1, NULL, 3], MAP(ARRAY['a'], ARRAY[1.5e0]),
		CAST(ROW(1, 'x') AS ROW(id integer, name varchar)),
		NULL, JSON '{"a":1}', UUID '6b7f2d5c-3a1e-4f0a-9b8c-2d1e0f3a4b5c',
		TIME '01:02:03', INTERVAL '3' DAY`)
	if err != nil {
		t.Fatalf("Query = %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("Next = false, %v", rows.Err())
	}
	v := rows.Values()
	ny, _ := time.LoadLocation("America/New_York")
	want := []any{
		true, int64(1), int64(2), int64(3), int64(9007199254740993),
		1.5, 2.25, nil, math.Inf(1),
		"12345678901234567890.123", "héllo", "ab", []byte{0, 0xff},
		time.Date(2026, 3, 4, 0, 0, 0, 0, time.UTC), time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.UTC),
		time.Date(2026, 3, 4, 5, 6, 7, 123000000, ny),
		time.Date(2026, 3, 4, 5, 6, 7, 0, time.FixedZone("+05:30", 5*3600+1800)),
		[]any{int64(1), nil, int64(3)}, map[string]any{"a": 1.5},
		[]any{int64(1), "x"},
		nil, `{"a":1}`, "6b7f2d5c-3a1e-4f0a-9b8c-2d1e0f3a4b5c",
		"01:02:03", "3 00:00:00.000",
	}
	if len(v) != len(want) {
		t.Fatalf("%d values, want %d", len(v), len(want))
	}
	for i := range want {
		if i == 7 {
			if f, ok := v[i].(float64); !ok || !math.IsNaN(f) {
				t.Errorf("value 7 = %#v, want NaN", v[i])
			}
			continue
		}
		if w, ok := want[i].(time.Time); ok {
			if g, ok := v[i].(time.Time); !ok || !g.Equal(w) || g.Location().String() != w.Location().String() {
				t.Errorf("value %d (%s) = %#v, want %v", i, rows.Columns()[i].Type, v[i], w)
			}
			continue
		}
		if !reflect.DeepEqual(v[i], want[i]) {
			t.Errorf("value %d (%s) = %#v, want %#v", i, rows.Columns()[i].Type, v[i], want[i])
		}
	}
	if rows.Next() {
		t.Error("a second row")
	}
	if err := rows.Err(); err != nil {
		t.Error(err)
	}
}

func TestLiveArguments(t *testing.T) {
	c := liveClient(t)
	ts := time.Date(2026, 1, 2, 3, 4, 5, 6000000, time.FixedZone("x", -7*3600))
	var (
		s   string
		n   int64
		f   float64
		b   []byte
		d   Decimal
		tm  time.Time
		day time.Time
		arr []any
		ok  bool
		nul *string
	)
	rows, err := c.Query(t.Context(), "SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?",
		"it's -- not; a 'comment'", int64(-42), 0.1, []byte("\x00\x01'"), Decimal("-12.50"),
		ts, Date{2026, 2, 28}, []int{1, 2}, true, nil)
	if err != nil {
		t.Fatalf("Query = %v", err)
	}
	if !rows.Next() {
		t.Fatalf("Next = false, %v", rows.Err())
	}
	if err := rows.Scan(&s, &n, &f, &b, &d, &tm, &day, &arr, &ok, &nul); err != nil {
		t.Fatalf("Scan = %v", err)
	}
	rows.Close()
	if s != "it's -- not; a 'comment'" || n != -42 || f != 0.1 || string(b) != "\x00\x01'" || d != "-12.50" ||
		!tm.Equal(ts) || !day.Equal(time.Date(2026, 2, 28, 0, 0, 0, 0, time.UTC)) ||
		!reflect.DeepEqual(arr, []any{int64(1), int64(2)}) || !ok || nul != nil {
		t.Errorf("got %q %d %v %q %q %v %v %v %v %v", s, n, f, b, d, tm, day, arr, ok, nul)
	}
}

func TestLivePaging(t *testing.T) {
	c := liveClient(t)
	rows, err := c.Query(t.Context(), "SELECT orderkey, totalprice FROM tpch.sf1.orders ORDER BY orderkey LIMIT 120000")
	if err != nil {
		t.Fatalf("Query = %v", err)
	}
	defer rows.Close()
	var count, last int64
	for rows.Next() {
		var key int64
		var price float64
		if err := rows.Scan(&key, &price); err != nil {
			t.Fatal(err)
		}
		if key <= last {
			t.Fatalf("key %d after %d", key, last)
		}
		last = key
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 120000 {
		t.Errorf("%d rows", count)
	}
}

func TestLiveExecAndSession(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	table := fmt.Sprintf("t%d", time.Now().UnixNano())
	if _, err := c.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS memory.caduceus"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, "USE memory.caduceus"); err != nil {
		t.Fatal(err)
	}
	if c.Catalog() != "memory" || c.Schema() != "caduceus" {
		t.Fatalf("after USE, %s.%s", c.Catalog(), c.Schema())
	}
	if _, err := c.Exec(ctx, "CREATE TABLE "+table+" (id bigint, name varchar)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP TABLE memory.caduceus."+table) })
	n, err := c.Exec(ctx, "INSERT INTO "+table+" VALUES (?, ?), (?, ?)", 1, "a", 2, nil)
	if err != nil || n != 2 {
		t.Fatalf("INSERT = %d, %v", n, err)
	}
	var count int64
	rows, err := c.Query(ctx, "SELECT count(*) FROM "+table+" WHERE name IS NULL")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		if err := rows.Scan(&count); err != nil {
			t.Fatal(err)
		}
	}
	if rows.Err() != nil || count != 1 {
		t.Errorf("count = %d, %v", count, rows.Err())
	}

	if _, err := c.Exec(ctx, "SET SESSION query_max_run_time = '17m'"); err != nil {
		t.Fatal(err)
	}
	if v, ok := c.SessionProperty("query_max_run_time"); !ok || v != "17m" {
		t.Errorf("session property = %q, %v", v, ok)
	}
	rows, err = c.Query(ctx, "SHOW SESSION LIKE 'query_max_run_time'")
	if err != nil {
		t.Fatal(err)
	}
	var name, value, def, typ, desc string
	for rows.Next() {
		if err := rows.Scan(&name, &value, &def, &typ, &desc); err != nil {
			t.Fatal(err)
		}
	}
	if value != "17m" {
		t.Errorf("SHOW SESSION says %q", value)
	}
	if _, err := c.Exec(ctx, "RESET SESSION query_max_run_time"); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.SessionProperty("query_max_run_time"); ok {
		t.Error("RESET SESSION left the property")
	}
}

func TestLiveErrors(t *testing.T) {
	c := liveClient(t)
	_, err := c.Query(t.Context(), "SELECT * FROM tpch.tiny.no_such_table")
	var e *Error
	if !errors.As(err, &e) || e.ErrorName != "TABLE_NOT_FOUND" || e.ErrorType != "USER_ERROR" || e.Line != 1 {
		t.Fatalf("err = %#v", err)
	}
	_, err = c.Query(t.Context(), "SELEC 1")
	if !errors.As(err, &e) || e.ErrorName != "SYNTAX_ERROR" {
		t.Fatalf("err = %v", err)
	}
	// A failure while rows stream.
	rows, err := c.Query(t.Context(), "SELECT CASE WHEN orderkey > 1000 THEN 1 / 0 ELSE 1 END FROM tpch.tiny.orders")
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
	}
	if !errors.As(err, &e) || e.ErrorName != "DIVISION_BY_ZERO" {
		t.Fatalf("err = %v", err)
	}
	// The client still works.
	if _, err := c.Exec(t.Context(), "SELECT 1"); err != nil {
		t.Fatal(err)
	}
}

func TestLiveCancel(t *testing.T) {
	c := liveClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	start := time.Now()
	rows, err := c.Query(ctx, "SELECT count(*) FROM tpch.sf100000.lineitem CROSS JOIN tpch.sf100000.lineitem")
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Errorf("took %v", d)
	}
	// The coordinator says the query was cancelled.
	deadline := time.Now().Add(20 * time.Second)
	for {
		rows, err := c.Query(t.Context(), "SELECT count(*) FROM system.runtime.queries WHERE state = 'RUNNING' AND query LIKE '%sf100000.lineitem CROSS JOIN%' AND query NOT LIKE '%system.runtime%'")
		if err != nil {
			t.Fatal(err)
		}
		var running int64
		for rows.Next() {
			_ = rows.Scan(&running)
		}
		if running == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d queries still running", running)
		}
		time.Sleep(200 * time.Millisecond)
	}

	// Closing rows early cancels too.
	rows, err = c.Query(t.Context(), "SELECT * FROM tpch.sf1.lineitem")
	if err != nil {
		t.Fatal(err)
	}
	rows.Next()
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
}
