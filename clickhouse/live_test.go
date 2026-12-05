// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"errors"
	"math/big"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The live tests run against the server CLICKHOUSE_URL names and are skipped
// without it. The user needs to create tables in its default database.

func connect(t testing.TB) *Conn {
	t.Helper()
	url := os.Getenv("CLICKHOUSE_URL")
	if url == "" {
		t.Skip("CLICKHOUSE_URL not set")
	}
	c, err := Connect(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func exec(t testing.TB, c *Conn, sql string, args ...any) Result {
	t.Helper()
	r, err := c.Exec(t.Context(), sql, args...)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return r
}

// TestLiveRoundTrip inserts every sample column with a batch and reads it
// back: what the encoders write, the server must take, and give back the
// same.
func TestLiveRoundTrip(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	var columns []string
	for i, col := range sampleColumns {
		if col.typ == "Nullable(Nothing)" {
			continue
		}
		columns = append(columns, "c"+strconv.Itoa(i)+" "+col.typ)
	}
	exec(t, c, "DROP TABLE IF EXISTS caduceus_types")
	// Variant is experimental before 25.3.
	variant := WithSettings(ctx, map[string]string{"allow_experimental_variant_type": "1"})
	if _, err := c.Exec(variant, "CREATE TABLE caduceus_types (n UInt8, "+strings.Join(columns, ", ")+") ENGINE = Memory"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP TABLE IF EXISTS caduceus_types") })
	batch, err := c.PrepareBatch(ctx, "INSERT INTO caduceus_types")
	if err != nil {
		t.Fatal(err)
	}
	for r := range 2 {
		row := []any{uint8(r)}
		for _, col := range sampleColumns {
			if col.typ != "Nullable(Nothing)" {
				row = append(row, col.values[r])
			}
		}
		if err := batch.Append(row...); err != nil {
			t.Fatal(err)
		}
	}
	result, err := batch.Send()
	if err != nil {
		t.Fatal(err)
	}
	if result.RowsAffected() != 2 {
		t.Errorf("RowsAffected %d", result.RowsAffected())
	}
	rows, err := c.Query(ctx, "SELECT * FROM caduceus_types ORDER BY n")
	if err != nil {
		t.Fatal(err)
	}
	r := 0
	for rows.Next() {
		i := 1
		for _, col := range sampleColumns {
			if col.typ == "Nullable(Nothing)" {
				continue
			}
			if got := rows.Value(i); !sameValue(got, col.values[r]) {
				t.Errorf("%s row %d: got %#v, want %#v", col.typ, r, got, col.values[r])
			}
			i++
		}
		r++
	}
	if err := rows.Close(); err != nil || r != 2 {
		t.Fatal(r, err)
	}
}

// TestLiveParameters binds what is hard to bind: text the escaped format
// escapes, quotes, NULL, arrays, times, and the extremes of the numbers.
func TestLiveParameters(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	tricky := "tab\there\\back'quote\"dq\nnewline\x00nul é"
	var s string
	if err := c.QueryRow(ctx, "SELECT ?", tricky).Scan(&s); err != nil || s != tricky {
		t.Errorf("%q, %v", s, err)
	}
	var arr []string
	if err := c.QueryRow(ctx, "SELECT ?", []string{"a'b", "c\\d", "e\tf"}).Scan(&arr); err != nil ||
		len(arr) != 3 || arr[0] != "a'b" || arr[1] != "c\\d" || arr[2] != "e\tf" {
		t.Errorf("%q, %v", arr, err)
	}
	var null *string
	if err := c.QueryRow(ctx, "SELECT ?", nil).Scan(&null); err != nil || null != nil {
		t.Errorf("%v, %v", null, err)
	}
	when := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	var at time.Time
	if err := c.QueryRow(ctx, "SELECT ?", when).Scan(&at); err != nil || !at.Equal(when) {
		t.Errorf("%v, %v", at, err)
	}
	var min, max int64
	var umax uint64
	if err := c.QueryRow(ctx, "SELECT ?, ?, ?", int64(-1<<63), int64(1<<63-1), uint64(1<<64-1)).Scan(&min, &max, &umax); err != nil ||
		min != -1<<63 || max != 1<<63-1 || umax != 1<<64-1 {
		t.Errorf("%d %d %d, %v", min, max, umax, err)
	}
	var diff int64
	if err := c.QueryRow(ctx, "SELECT 1-?", -5).Scan(&diff); err != nil || diff != 6 {
		t.Errorf("1-(-5) = %d, %v", diff, err)
	}
	var sum int64
	if err := c.QueryRow(ctx, "SELECT {a:Int32} + {b:Int32}", Named("a", 40), Named("b", 2)).Scan(&sum); err != nil || sum != 42 {
		t.Errorf("%d, %v", sum, err)
	}
	var addr netip.Addr
	if err := c.QueryRow(ctx, "SELECT ?", netip.MustParseAddr("10.0.0.1")).Scan(&addr); err != nil || addr.String() != "10.0.0.1" {
		t.Errorf("%v, %v", addr, err)
	}
	var n big.Int
	huge, _ := new(big.Int).SetString("-57896044618658097711785492504343953926634992332820282019728792003956564819968", 10)
	if err := c.QueryRow(ctx, "SELECT ?", huge).Scan(&n); err != nil || n.Cmp(huge) != 0 {
		t.Errorf("%v, %v", &n, err)
	}
}

func TestLiveException(t *testing.T) {
	c := connect(t)
	_, err := c.Exec(t.Context(), "SELECT * FROM caduceus_no_such_table")
	var e *Exception
	if !errors.As(err, &e) || e.Code != CodeUnknownTable {
		t.Fatalf("%v", err)
	}
	_, err = c.Exec(t.Context(), "SELEKT 1")
	if !errors.As(err, &e) || e.Code != CodeSyntaxError {
		t.Fatalf("%v", err)
	}
	// An exception in the middle of the rows ends them with it.
	rows, err := c.Query(t.Context(), "SELECT throwIf(number = 70000) FROM numbers(100000) SETTINGS max_block_size = 1000")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	if !errors.As(rows.Err(), &e) || n >= 100000 {
		t.Errorf("%d rows, %v", n, rows.Err())
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Errorf("the connection broke: %v", err)
	}
}

func TestLiveExec(t *testing.T) {
	c := connect(t)
	exec(t, c, "CREATE OR REPLACE TABLE caduceus_exec (a Int64, b String) ENGINE = Memory")
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP TABLE IF EXISTS caduceus_exec") })
	if r := exec(t, c, "INSERT INTO caduceus_exec VALUES (1, 'x'), (2, 'y')"); r.RowsAffected() != 2 {
		t.Errorf("RowsAffected %d", r.RowsAffected())
	}
	if r := exec(t, c, "INSERT INTO caduceus_exec VALUES (?, ?)", 3, "it's"); r.RowsAffected() != 1 {
		t.Errorf("RowsAffected %d", r.RowsAffected())
	}
	var b string
	if err := c.QueryRow(t.Context(), "SELECT b FROM caduceus_exec WHERE a = ?", 3).Scan(&b); err != nil || b != "it's" {
		t.Errorf("%q, %v", b, err)
	}
	if err := c.QueryRow(t.Context(), "SELECT b FROM caduceus_exec WHERE a = 99").Scan(&b); !errors.Is(err, ErrNoRows) {
		t.Errorf("%v", err)
	}
}

// TestLiveLargeResult reads a result of many blocks, the buffer growing and
// the decoders reused from one block to the next.
func TestLiveLargeResult(t *testing.T) {
	c := connect(t)
	rows, err := c.Query(t.Context(), "SELECT number, repeat('x', number % 300), [number] FROM numbers(300000)")
	if err != nil {
		t.Fatal(err)
	}
	var (
		n   uint64
		s   string
		arr []uint64
		i   uint64
	)
	for rows.Next() {
		if err := rows.Scan(&n, &s, &arr); err != nil {
			t.Fatal(err)
		}
		if n != i || len(s) != int(i%300) || len(arr) != 1 || arr[0] != i {
			t.Fatalf("row %d: %d %d %v", i, n, len(s), arr)
		}
		i++
	}
	if err := rows.Close(); err != nil || i != 300000 {
		t.Fatal(i, err)
	}
}

func TestLiveCancel(t *testing.T) {
	c := connect(t)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, err := c.Exec(ctx, "SELECT sleep(2)")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("%v", err)
	}
	if !c.IsClosed() {
		t.Error("an interrupted connection stayed open")
	}
}

func TestLiveBusy(t *testing.T) {
	c := connect(t)
	rows, err := c.Query(t.Context(), "SELECT number FROM numbers(10)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(t.Context(), "SELECT 1"); !errors.Is(err, ErrConnBusy) {
		t.Errorf("%v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Errorf("a second Close: %v", err)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Error(err)
	}
}

// TestLiveBatch covers the batch's edges: a flush in the middle, a refused
// row, and an abort, which must insert nothing.
func TestLiveBatch(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	exec(t, c, "CREATE OR REPLACE TABLE caduceus_batch (a UInt32, b LowCardinality(String), c Array(String)) ENGINE = Memory")
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP TABLE IF EXISTS caduceus_batch") })
	b, err := c.PrepareBatch(ctx, "INSERT INTO caduceus_batch (a, b, c) VALUES (?, ?, ?)")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		if err := b.Append(i, []string{"x", "y", "z"}[i%3], []string{"e"}); err != nil {
			t.Fatal(err)
		}
		if i == 499 {
			if err := b.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := b.Append(-1, "x", nil); err == nil {
		t.Error("-1 fit in a UInt32")
	}
	if r, err := b.Send(); err != nil || r.RowsAffected() != 1000 {
		t.Fatal(r.RowsAffected(), err)
	}
	if _, err := b.Send(); !errors.Is(err, ErrBatchDone) {
		t.Errorf("a second Send: %v", err)
	}
	var n uint64
	if err := c.QueryRow(ctx, "SELECT count() FROM caduceus_batch WHERE b = 'y'").Scan(&n); err != nil || n != 333 {
		t.Errorf("%d, %v", n, err)
	}

	aborted, err := c.PrepareBatch(ctx, "INSERT INTO caduceus_batch")
	if err != nil {
		t.Fatal(err)
	}
	_ = aborted.Append(1, "a", []string{})
	_ = aborted.Abort()
	_ = aborted.Abort()
	if !c.IsClosed() {
		t.Error("an aborted batch left the connection open")
	}
	other := connect(t)
	if err := other.QueryRow(ctx, "SELECT count() FROM caduceus_batch").Scan(&n); err != nil || n != 1000 {
		t.Errorf("%d, %v", n, err)
	}
	if _, err := other.PrepareBatch(ctx, "INSERT INTO caduceus_no_such_table"); err == nil {
		t.Error("a batch into no table")
	}
	if err := other.Ping(ctx); err != nil {
		t.Errorf("a refused batch broke the connection: %v", err)
	}
}

func TestLiveSettings(t *testing.T) {
	url := os.Getenv("CLICKHOUSE_URL")
	if url == "" {
		t.Skip("CLICKHOUSE_URL not set")
	}
	config, err := ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.Settings = map[string]string{"max_block_size": "123"}
	c, err := ConnectConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(t.Context())
	var v string
	if err := c.QueryRow(t.Context(), "SELECT getSetting('max_block_size')").Scan(&v); err != nil || v != "123" {
		t.Errorf("%q, %v", v, err)
	}
	config.Settings = map[string]string{"no_such_setting": "1"}
	bad, err := ConnectConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close(t.Context())
	if _, err := bad.Exec(t.Context(), "SELECT 1"); err == nil {
		t.Error("a misspelled setting was ignored")
	}
}

// TestLiveCloseCancels closes a result of a hundred million rows after its
// first. Close used to read every one of them to the end.
func TestLiveCloseCancels(t *testing.T) {
	c := connect(t)
	rows, err := c.Query(t.Context(), "SELECT number FROM numbers(100000000)")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal(rows.Err())
	}
	start := time.Now()
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("Close took %v", elapsed)
	}
	var n int64
	if err := c.QueryRow(t.Context(), "SELECT ?", 7).Scan(&n); err != nil || n != 7 {
		t.Errorf("after the cancel: %d, %v", n, err)
	}
}
