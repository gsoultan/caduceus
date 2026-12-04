// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"fmt"
	"math/big"
	"net"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// TestLiveCommitLog needs CASSANDRA_URL and CASSANDRA_CDC_DIR, the node's
// cdc_raw directory, readable here: Cassandra with cdc_enabled: true.
func TestLiveCommitLog(t *testing.T) {
	dir := os.Getenv("CASSANDRA_CDC_DIR")
	if dir == "" {
		t.Skip("CASSANDRA_CDC_DIR is not set")
	}
	s := liveSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	var release string
	if err := s.QueryRow(ctx, "SELECT release_version FROM system.local").Scan(&release); err != nil {
		t.Fatal(err)
	}
	vector := !strings.HasPrefix(release, "4.")
	vecCol := ""
	if vector {
		vecCol = ", vec vector<float, 3>"
	}
	wide := make([]string, 70)
	for i := range wide {
		wide[i] = fmt.Sprintf("w%02d int", i)
	}
	for _, q := range []string{
		"DROP TABLE IF EXISTS cl_main",
		"DROP TABLE IF EXISTS cl_wide",
		"DROP TABLE IF EXISTS cl_other",
		"DROP TYPE IF EXISTS cl_addr",
		"CREATE TYPE cl_addr (street text, zip int)",
		`CREATE TABLE cl_main (p1 int, p2 text, c1 int, c2 text, st text static,
			v text, n bigint, d double, b boolean, u uuid, ts timestamp, dt date, tm time, si smallint, ti tinyint,
			vi varint, dc decimal, ip inet, bl blob, dur duration,
			l list<int>, s set<text>, m map<text, int>, a cl_addr, fa frozen<cl_addr>, tu tuple<int, text>, fl frozen<list<int>>` + vecCol + `,
			PRIMARY KEY ((p1, p2), c1, c2)) WITH CLUSTERING ORDER BY (c1 DESC, c2 ASC) AND cdc = true`,
		"CREATE TABLE cl_wide (id int PRIMARY KEY, " + strings.Join(wide, ", ") + ") WITH cdc = true",
		"CREATE TABLE cl_other (id int PRIMARY KEY, v text)", // cdc off: not read
	} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	ts := time.Date(2026, 12, 4, 1, 2, 3, 4_000_000, time.UTC)
	u, _ := ParseUUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	insert := `INSERT INTO cl_main (p1, p2, c1, c2, v, n, d, b, u, ts, dt, tm, si, ti, vi, dc, ip, bl, dur, l, s, m, a, fa, tu, fl) VALUES
		(1, 'p', 10, 'x', 'hello', 42, 2.5, true, ?, ?, '2026-12-04', '01:02:03.000000004', 7, 8, 123456789012345678901234567890, 12.345,
		'10.0.0.1', 0x0102, 1h2m, [1, 2], {'a', 'b'}, {'k': 1}, {street: 'Main', zip: 12345}, {street: 'Frozen', zip: 1}, (5, 'five'), [9, 8])`
	writes := []string{
		insert,
		"UPDATE cl_main SET v = null, n = 7, l = l + [3], s = s - {'a'}, m['z'] = 26, a.zip = 99 WHERE p1 = 1 AND p2 = 'p' AND c1 = 10 AND c2 = 'x'",
		"UPDATE cl_main USING TTL 1000 SET v = 'ttl' WHERE p1 = 1 AND p2 = 'p' AND c1 = 10 AND c2 = 'x'",
		"UPDATE cl_main SET st = 'S' WHERE p1 = 1 AND p2 = 'p'",
		"DELETE l FROM cl_main WHERE p1 = 1 AND p2 = 'p' AND c1 = 10 AND c2 = 'x'",
		"UPDATE cl_main SET m = {'new': 1} WHERE p1 = 1 AND p2 = 'p' AND c1 = 10 AND c2 = 'x'",
		"DELETE FROM cl_main WHERE p1 = 1 AND p2 = 'p' AND c1 > 5 AND c1 <= 10",
		"DELETE FROM cl_main WHERE p1 = 1 AND p2 = 'p' AND c1 = 10 AND c2 = 'x'",
		"INSERT INTO cl_other (id, v) VALUES (1, 'skip')",
		"DELETE FROM cl_main WHERE p1 = 1 AND p2 = 'p'",
		"INSERT INTO cl_wide (id, w00, w69) VALUES (1, 0, 69)",
		"INSERT INTO cl_wide (id, " + names(0, 60) + ") VALUES (2, " + nums(0, 60) + ")",
	}
	if vector {
		writes = append(writes, "UPDATE cl_main SET vec = [1.5, 2.5, 3.5] WHERE p1 = 2 AND p2 = 'v' AND c1 = 1 AND c2 = 'v'")
	}
	for i, q := range writes {
		args := []any{}
		if i == 0 {
			args = []any{u, ts}
		}
		if err := s.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := s.NewCommitLogSource(ctx, CommitLogOptions{Dir: dir, Tables: []string{"caduceus.cl_other"}}); err == nil {
		t.Error("a table without cdc was accepted")
	}
	b := (&Batch{Type: LoggedBatch}).
		Add("INSERT INTO cl_main (p1, p2, c1, c2, v) VALUES (3, 'b', 1, 'one', 'first')").
		Add("INSERT INTO cl_main (p1, p2, c1, c2, v) VALUES (3, 'b', 2, 'two', 'second')")
	if err := s.ExecBatch(ctx, b); err != nil {
		t.Fatal(err)
	}

	want := 13
	if vector {
		want++
	}
	tables := []string{"caduceus.*"}
	got := readCommitLog(t, ctx, s, CommitLogOptions{Dir: dir, Tables: tables, PollInterval: 200 * time.Millisecond}, want)

	key := map[string]any{"p1": int32(1), "p2": "p", "c1": int32(10), "c2": "x"}
	pkey := map[string]any{"p1": int32(1), "p2": "p"}
	check := func(i int, op cdc.Op, k map[string]any) cdc.Change {
		t.Helper()
		c := got[i]
		if c.Op != op || !reflect.DeepEqual(c.Key, k) || c.Table.Database != "caduceus" {
			t.Fatalf("change %d: %s %v %v, want %s %v", i, c.Op, c.Table, c.Key, op, k)
		}
		if c.Committed.Before(time.Now().Add(-time.Hour)) || c.TxID == "" {
			t.Errorf("change %d: committed %v, tx %q", i, c.Committed, c.TxID)
		}
		return c
	}
	c := check(0, cdc.Insert, key)
	vi, _ := new(big.Int).SetString("123456789012345678901234567890", 10)
	wantAfter := map[string]any{
		"v": "hello", "n": int64(42), "d": 2.5, "b": true, "u": u, "ts": ts,
		"dt": time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC), "tm": time.Hour + 2*time.Minute + 3*time.Second + 4,
		"si": int16(7), "ti": int8(8), "vi": vi, "dc": Decimal{Unscaled: big.NewInt(12345), Scale: 3},
		"ip": net.ParseIP("10.0.0.1").To4(), "bl": []byte{1, 2}, "dur": Duration{Nanoseconds: int64(time.Hour + 2*time.Minute)},
		"l": []any{int32(1), int32(2)}, "s": []any{"a", "b"}, "m": map[any]any{"k": int32(1)},
		"a": map[string]any{"street": "Main", "zip": int32(12345)}, "fa": map[string]any{"street": "Frozen", "zip": int32(1)},
		"tu": []any{int32(5), "five"}, "fl": []any{int32(9), int32(8)},
	}
	for k, w := range wantAfter {
		if !reflect.DeepEqual(c.After[k], w) {
			t.Errorf("insert %s: got %#v, want %#v", k, c.After[k], w)
		}
	}
	if len(c.After) != len(wantAfter) {
		t.Errorf("insert: %d columns: %v", len(c.After), c.After)
	}

	c = check(1, cdc.Update, key)
	if !reflect.DeepEqual(c.After, map[string]any{"n": int64(7), "l": []any{int32(3)}, "m": map[any]any{"z": int32(26)}, "a": map[string]any{"zip": int32(99)}}) ||
		!slices.Equal(c.Removed, []string{"v"}) {
		t.Errorf("update: %v removed %v", c.After, c.Removed)
	}
	if c = check(2, cdc.Update, key); c.After["v"] != "ttl" {
		t.Errorf("ttl update: %v", c.After)
	}
	if c = check(3, cdc.Update, pkey); !reflect.DeepEqual(c.After, map[string]any{"st": "S"}) {
		t.Errorf("static update: %v", c.After)
	}
	if c = check(4, cdc.Update, key); len(c.After) != 0 || !slices.Equal(c.Removed, []string{"l"}) {
		t.Errorf("collection delete: %v %v", c.After, c.Removed)
	}
	if c = check(5, cdc.Update, key); !reflect.DeepEqual(c.After, map[string]any{"m": map[any]any{"new": int32(1)}}) || len(c.Removed) != 0 {
		t.Errorf("collection replace: %v %v", c.After, c.Removed)
	}
	// c1 is DESC: the range runs from 10 down to 5.
	if c = check(6, cdc.Delete, pkey); c.Statement != "c1 >= 10 AND c1 < 5" && c.Statement != `"c1" >= 10 AND "c1" < 5` {
		t.Errorf("range delete: %q", c.Statement)
	}
	check(7, cdc.Delete, key)
	check(8, cdc.Delete, pkey)
	if c = check(9, cdc.Insert, map[string]any{"id": int32(1)}); !reflect.DeepEqual(c.After, map[string]any{"w00": int32(0), "w69": int32(69)}) {
		t.Errorf("wide few: %v", c.After)
	}
	if c = check(10, cdc.Insert, map[string]any{"id": int32(2)}); len(c.After) != 60 || c.After["w59"] != int32(59) {
		t.Errorf("wide many: %v", c.After)
	}
	next := 11
	if vector {
		if c = check(next, cdc.Update, map[string]any{"p1": int32(2), "p2": "v", "c1": int32(1), "c2": "v"}); !reflect.DeepEqual(c.After["vec"], []float32{1.5, 2.5, 3.5}) {
			t.Errorf("vector: %#v", c.After["vec"])
		}
		next++
	}
	// One mutation, its rows in clustering order: c1 descending.
	first := check(next, cdc.Insert, map[string]any{"p1": int32(3), "p2": "b", "c1": int32(2), "c2": "two"})
	second := check(next+1, cdc.Insert, map[string]any{"p1": int32(3), "p2": "b", "c1": int32(1), "c2": "one"})
	if first.Position != "" || second.Position == "" || first.TxID != second.TxID {
		t.Errorf("batch: positions %q %q, tx %q %q", first.Position, second.Position, first.TxID, second.TxID)
	}
	for i, c := range got[:next] {
		if c.Position == "" {
			t.Errorf("change %d has no position", i)
		}
	}

	// A source resumed after the static update reads the rest the same.
	rest := readCommitLog(t, ctx, s, CommitLogOptions{Dir: dir, Tables: tables, Resume: got[3].Position, PollInterval: 200 * time.Millisecond}, want-4)
	for i := range rest {
		if !reflect.DeepEqual(rest[i], got[i+4]) {
			t.Fatalf("resumed change %d: %+v, want %+v", i, rest[i], got[i+4])
		}
	}
}

// readCommitLog reads the n changes to the test's tables that come after
// the ones in older segments.
func readCommitLog(t *testing.T, ctx context.Context, s *Session, opts CommitLogOptions, n int) []cdc.Change {
	t.Helper()
	src, err := s.NewCommitLogSource(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close(ctx)
	var out []cdc.Change
	for len(out) < n {
		c, err := src.Next(ctx)
		if err != nil {
			t.Fatalf("after %d changes: %v", len(out), err)
		}
		if c.Table.Table == "cl_other" {
			t.Fatalf("a table without cdc: %+v", c)
		}
		out = append(out, c)
	}
	return out
}

func names(from, to int) string {
	var parts []string
	for i := from; i < to; i++ {
		parts = append(parts, fmt.Sprintf("w%02d", i))
	}
	return strings.Join(parts, ", ")
}

func nums(from, to int) string {
	var parts []string
	for i := from; i < to; i++ {
		parts = append(parts, fmt.Sprint(i))
	}
	return strings.Join(parts, ", ")
}
