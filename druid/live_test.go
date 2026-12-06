// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package druid

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The live tests run against the router DRUID_URL names, such as
// druid://127.0.0.1:8888, and are skipped without it.
func liveClient(t *testing.T) *Client {
	t.Helper()
	u := os.Getenv("DRUID_URL")
	if u == "" {
		t.Skip("DRUID_URL not set")
	}
	c, err := Connect(t.Context(), u)
	if err != nil {
		t.Fatalf("Connect = %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// ingest loads a small datasource with SQL-based ingestion and waits until
// it can be queried.
func ingest(t *testing.T, c *Client) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	ds := fmt.Sprintf("caduceus_%d", time.Now().UnixNano())
	rows := []string{
		`{"ts":"2026-01-01T00:00:00Z","name":"alpha","n":1,"score":1.5,"tags":["a","b"]}`,
		`{"ts":"2026-01-01T01:00:00Z","name":"beta","n":2,"score":2.5,"tags":["b"]}`,
		`{"ts":"2026-01-02T00:00:00Z","name":"o'neil","n":3,"score":-1,"tags":[]}`,
	}
	input, _ := json.Marshal(map[string]any{"type": "inline", "data": strings.Join(rows, "\n")})
	sql := `REPLACE INTO "` + ds + `" OVERWRITE ALL
SELECT TIME_PARSE("ts") AS __time, "name", "n", "score", "tags"
FROM TABLE(EXTERN(?, '{"type":"json"}', '[{"name":"ts","type":"string"},{"name":"name","type":"string"},{"name":"n","type":"long"},{"name":"score","type":"double"},{"name":"tags","type":"ARRAY<STRING>"}]'))
PARTITIONED BY DAY`
	id, err := c.SubmitSQLTask(ctx, sql, string(input))
	if err != nil {
		t.Fatalf("SubmitSQLTask = %v", err)
	}
	if task, err := c.WaitTask(ctx, id); err != nil {
		t.Fatalf("WaitTask = %+v, %v", task, err)
	}
	t.Cleanup(func() { _ = c.DropDatasource(context.Background(), ds) })
	for {
		rows, err := c.Query(ctx, `SELECT COUNT(*) FROM "`+ds+`"`)
		if err == nil {
			var n int64
			for rows.Next() {
				rows.Scan(&n)
			}
			if rows.Err() == nil && n == 3 {
				return ds
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the datasource never loaded: %v", err)
		case <-time.After(time.Second):
		}
	}
}

func TestLiveQuery(t *testing.T) {
	c := liveClient(t)
	ds := ingest(t, c)
	ctx := t.Context()
	rows, err := c.Query(ctx, `SELECT __time, name, n, score, tags, n > 1, CAST(NULL AS VARCHAR), TIME_FLOOR(__time, 'P1D')
		FROM "`+ds+`" WHERE name <> ? AND n >= ? ORDER BY __time`, "nobody", 1)
	if err != nil {
		t.Fatal(err)
	}
	cols := rows.Columns()
	if cols[0].Name != "__time" || cols[0].SQLType != "TIMESTAMP" || cols[2].SQLType != "BIGINT" || cols[4].Type != "ARRAY<STRING>" {
		t.Errorf("columns = %+v", cols)
	}
	var got [][]any
	for rows.Next() {
		got = append(got, append([]any(nil), rows.Values()...))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("%d rows", len(got))
	}
	want0 := []any{time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), "alpha", int64(1), 1.5, []any{"a", "b"}, false, nil, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	if !reflect.DeepEqual(got[0], want0) {
		t.Errorf("row 0 = %#v", got[0])
	}
	if got[2][1] != "o'neil" || got[2][3] != -1.0 {
		t.Errorf("row 2 = %#v", got[2])
	}

	var name string
	var n int
	var when time.Time
	var missing *string
	rows, err = c.Query(ctx, `SELECT name, n, __time, CAST(NULL AS VARCHAR) FROM "`+ds+`" WHERE __time = ?`, time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		if err := rows.Scan(&name, &n, &when, &missing); err != nil {
			t.Fatal(err)
		}
	}
	if rows.Err() != nil || name != "beta" || n != 2 || when.Hour() != 1 || missing != nil {
		t.Errorf("scan = %q %d %v %v, %v", name, n, when, missing, rows.Err())
	}

	res, err := c.Native(ctx, map[string]any{
		"queryType": "timeseries", "dataSource": ds, "granularity": "day",
		"intervals":    []string{"2026-01-01/2026-01-03"},
		"aggregations": []any{map[string]any{"type": "longSum", "name": "total", "fieldName": "n"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var series []struct {
		Result struct {
			Total int64 `json:"total"`
		} `json:"result"`
	}
	if err := json.Unmarshal(res, &series); err != nil || len(series) != 2 || series[0].Result.Total != 3 || series[1].Result.Total != 3 {
		t.Errorf("native = %s, %v", res, err)
	}
	names, err := c.Datasources(ctx)
	if err != nil || !contains(names, ds) {
		t.Errorf("Datasources = %v, %v", names, err)
	}
}

func TestLiveErrors(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	_, err := c.Query(ctx, "SELEC 1")
	var e *Error
	if !errors.As(err, &e) || e.Status != 400 || e.Message == "" {
		t.Fatalf("syntax error = %#v", err)
	}
	_, err = c.Query(ctx, "SELECT * FROM caduceus_no_such_table")
	if !errors.As(err, &e) || !strings.Contains(e.Message, "caduceus_no_such_table") {
		t.Fatalf("missing table = %v", err)
	}
	if _, err := c.SubmitSQLTask(ctx, "INSERT INTO nowhere SELEC 1"); !errors.As(err, &e) {
		t.Errorf("bad ingestion = %v", err)
	}
	if _, err := c.Query(ctx, "SELECT ?", struct{}{}); err == nil {
		t.Error("a struct parameter was sent")
	}
}

func TestLiveSystemTables(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	rows, err := c.Query(ctx, "SELECT server, server_type, max_size FROM sys.servers")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		var server, typ string
		var size int64
		if err := rows.Scan(&server, &typ, &size); err != nil {
			t.Fatal(err)
		}
		n++
	}
	if rows.Err() != nil || n == 0 {
		t.Errorf("%d servers, %v", n, rows.Err())
	}
	// Closing early cancels; the client goes on working.
	rows, err = c.Query(ctx, "SELECT * FROM sys.segments CROSS JOIN sys.servers")
	if err != nil {
		t.Fatal(err)
	}
	rows.Next()
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Version(ctx); err != nil || v == "" {
		t.Errorf("Version = %q, %v", v, err)
	}
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
