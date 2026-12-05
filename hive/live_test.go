// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package hive

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// The live tests run against the server HIVE_URL names, such as
// hive://127.0.0.1:10000/default for HiveServer2 or the Spark Thrift
// Server.
func liveClient(t *testing.T, options string) (*Client, context.Context) {
	t.Helper()
	url := os.Getenv("HIVE_URL")
	if url == "" {
		t.Skip("HIVE_URL is not set")
	}
	if options != "" {
		if strings.Contains(url, "?") {
			url += "&" + options
		} else {
			url += "?" + options
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	c, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, ctx
}

func isSpark(t *testing.T, ctx context.Context, c *Client) bool {
	v, err := c.Version(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Log("server:", v)
	return strings.Contains(strings.ToLower(v), "spark")
}

func one(t *testing.T, ctx context.Context, c *Client, query string, args ...any) []any {
	t.Helper()
	rows, err := c.Query(ctx, query, args...)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("%s: no row: %v", query, rows.Err())
	}
	out := append([]any(nil), rows.Values()...)
	if rows.Next() {
		t.Fatalf("%s: more than one row", query)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestLiveTypes(t *testing.T) {
	c, ctx := liveClient(t, "")
	isSpark(t, ctx, c)
	row := one(t, ctx, c, `SELECT
		true, CAST(-7 AS TINYINT), CAST(300 AS SMALLINT), 70000, 9000000000000,
		CAST(1.5 AS FLOAT), CAST(2.25 AS DOUBLE), 'str', CAST('vc' AS VARCHAR(10)),
		CAST(12.345 AS DECIMAL(10,3)), CAST('2024-02-29 13:14:15.123456' AS TIMESTAMP),
		CAST('2024-02-29' AS DATE), CAST('bin' AS BINARY), array(1, 2), map('k', 1),
		named_struct('a', 1), CAST(NULL AS INT)`)
	want := []any{
		true, int64(-7), int64(300), int64(70000), int64(9000000000000),
		1.5, 2.25, "str", "vc",
		"12.345", time.Date(2024, 2, 29, 13, 14, 15, 123456000, time.UTC),
		time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC), []byte("bin"), nil, nil,
		nil, nil,
	}
	for i, w := range want {
		got := row[i]
		switch i {
		case 13, 14, 15:
			// Complex types come as JSON text; Hive and Spark space it
			// differently.
			s, ok := got.(string)
			if !ok || !strings.ContainsAny(s, "[{") {
				t.Errorf("column %d: %#v", i, got)
			}
			continue
		case 12:
			if b, ok := got.([]byte); !ok || string(b) != "bin" {
				t.Errorf("column %d: %#v", i, got)
			}
			continue
		}
		if got != w {
			t.Errorf("column %d: %#v, want %#v", i, got, w)
		}
	}
}

func TestLiveBind(t *testing.T) {
	c, ctx := liveClient(t, "")
	tricky := "it's a \\ \"test\"\n\ttab ünïcödé ? -- not a comment"
	row := one(t, ctx, c, "SELECT ?, ?, ?, ?, ?, ?", tricky, int64(-42), 0.5, true, nil, []byte{0, 0xff, 'a'})
	if row[0] != tricky || row[1] != int64(-42) || row[3] != true || row[4] != nil {
		t.Fatalf("%#v", row)
	}
	if f, ok := row[2].(float64); ok && f != 0.5 {
		t.Fatalf("%#v", row[2])
	} else if s, ok := row[2].(string); ok && s != "0.5" {
		t.Fatalf("%#v", row[2])
	}
	if b, ok := row[5].([]byte); !ok || string(b) != "\x00\xffa" {
		t.Fatalf("%#v", row[5])
	}
	ts := time.Date(2023, 12, 31, 23, 59, 58, 123000000, time.UTC)
	if row := one(t, ctx, c, "SELECT ?", ts); row[0] != ts {
		t.Fatalf("%#v", row[0])
	}
}

func TestLiveTableAndBatches(t *testing.T) {
	c, ctx := liveClient(t, "fetch_size=100")
	table := fmt.Sprintf("caduceus_live_%d", time.Now().UnixNano())
	if err := c.Exec(ctx, "CREATE TABLE "+table+" (id INT, name STRING)"); err != nil {
		t.Fatal(err)
	}
	defer c.Exec(context.WithoutCancel(ctx), "DROP TABLE IF EXISTS "+table)
	if err := c.Exec(ctx, "INSERT INTO "+table+" VALUES (?, ?), (?, ?)", 1, "one", 2, "it's two"); err != nil {
		t.Fatal(err)
	}
	rows, err := c.Query(ctx, "SELECT id, name FROM "+table+" ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var id int
		var name string
		if err := rows.Scan(&id, &name); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%d %s", id, name))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "1 one,2 it's two" {
		t.Fatalf("%q", got)
	}

	// 2,500 rows in batches of 100.
	rows, err = c.Query(ctx, "SELECT pos FROM (SELECT posexplode(split(space(2499), ' '))) t")
	if err != nil {
		t.Fatal(err)
	}
	sum, n := int64(0), 0
	for rows.Next() {
		var pos int64
		if err := rows.Scan(&pos); err != nil {
			t.Fatal(err)
		}
		sum += pos
		n++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if n != 2500 || sum != 2499*2500/2 {
		t.Fatalf("%d rows summing to %d", n, sum)
	}

	// The catalog calls find the table.
	trows, err := c.Tables(ctx, "default", table)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for trows.Next() {
		for _, v := range trows.Values() {
			if s, _ := v.(string); strings.EqualFold(s, table) {
				found = true
			}
		}
	}
	if err := trows.Err(); err != nil || !found {
		t.Fatalf("table not listed: %v", err)
	}
	crows, err := c.TableColumns(ctx, "default", table, "%")
	if err != nil {
		t.Fatal(err)
	}
	ncols := 0
	for crows.Next() {
		ncols++
	}
	if err := crows.Err(); err != nil || ncols != 2 {
		t.Fatalf("%d columns: %v", ncols, err)
	}
	srows, err := c.Schemas(ctx, "def%")
	if err != nil {
		t.Fatal(err)
	}
	if !srows.Next() || srows.Values()[0] != "default" {
		t.Fatalf("schemas: %v %v", srows.Values(), srows.Err())
	}
	srows.Close()
}

func TestLiveErrors(t *testing.T) {
	c, ctx := liveClient(t, "pool_max_conns=1")
	err := c.Exec(ctx, "SELECT * FROM caduceus_no_such_table")
	var e *Error
	if !errors.As(err, &e) || e.Message == "" {
		t.Fatalf("error %v", err)
	}
	t.Log(e)
	err = c.Exec(ctx, "SELEC 1")
	if !errors.As(err, &e) {
		t.Fatalf("error %v", err)
	}
	// The session survives both.
	if row := one(t, ctx, c, "SELECT 1"); row[0] != int64(1) {
		t.Fatalf("%#v", row)
	}
	if s := c.Stat(); s.TotalConns() != 1 {
		t.Fatalf("%d sessions", s.TotalConns())
	}
}

func TestLiveSettings(t *testing.T) {
	c, ctx := liveClient(t, "caduceus.test.setting=on")
	rows, err := c.Query(ctx, "SET caduceus.test.setting")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var text []string
	for rows.Next() {
		for _, v := range rows.Values() {
			text = append(text, fmt.Sprint(v))
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(text, " "), "on") {
		t.Fatalf("%q", text)
	}
}

func TestLiveCancel(t *testing.T) {
	c, ctx := liveClient(t, "")
	spark := isSpark(t, ctx, c)
	sleep := "SELECT reflect('java.lang.Thread', 'sleep', CAST(60000 AS BIGINT))"
	if spark {
		sleep = "SELECT java_method('java.lang.Thread', 'sleep', CAST(60000 AS BIGINT))"
	}
	qctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	start := time.Now()
	rows, err := c.Query(qctx, sleep)
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		rows.Close()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v", err)
	}
	if took := time.Since(start); took > 20*time.Second {
		t.Fatalf("took %v", took)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}
