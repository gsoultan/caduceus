// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// liveSessionWith connects as liveSession does, with options added to the
// URL.
func liveSessionWith(t *testing.T, options string) *Session {
	t.Helper()
	url := os.Getenv("CASSANDRA_URL")
	if url == "" {
		t.Skip("CASSANDRA_URL not set")
	}
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s, err := Connect(ctx, url+sep+options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Exec(ctx, "CREATE KEYSPACE IF NOT EXISTS caduceus WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"); err != nil {
		t.Fatal(err)
	}
	if err := s.Exec(ctx, "USE caduceus"); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestLiveCompression(t *testing.T) {
	s := liveSessionWith(t, "compression=lz4")
	ctx := t.Context()
	for _, q := range []string{
		"DROP TABLE IF EXISTS compressed",
		"CREATE TABLE compressed (id int PRIMARY KEY, body blob, note text)",
	} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	big := bytes.Repeat([]byte("caduceus compresses frames "), 40000) // about 1 MiB
	for i := range 20 {
		if err := s.Exec(ctx, "INSERT INTO compressed (id, body, note) VALUES (?, ?, ?)", i, big[:len(big)-i], fmt.Sprint("row ", i)); err != nil {
			t.Fatal(err)
		}
	}
	it := s.Query(ctx, "SELECT id, body, note FROM compressed", WithPageSize(3))
	n := 0
	for it.Next() {
		var id int
		var body []byte
		var note string
		if err := it.Scan(&id, &body, &note); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(body, big[:len(big)-id]) || note != fmt.Sprint("row ", id) {
			t.Fatalf("row %d came back changed", id)
		}
		n++
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if n != 20 {
		t.Fatalf("read %d rows, want 20", n)
	}
	// Every connection the session opened speaks compressed.
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, h := range s.hosts {
		h.mu.Lock()
		for _, c := range h.conns {
			if !c.compress {
				t.Errorf("a connection to %s is not compressed", h.addr)
			}
		}
		h.mu.Unlock()
	}
}

func TestLiveRoutedFromFirstRun(t *testing.T) {
	s := liveSession(t)
	ctx := t.Context()
	for _, q := range []string{
		"DROP TABLE IF EXISTS routed",
		"CREATE TABLE routed (a int, b text, c int, PRIMARY KEY ((a, b), c))",
	} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	const insert = "INSERT INTO routed (a, b, c) VALUES (?, ?, ?)"
	if rt := s.routeFor(insert, []any{1, "x", 2}); rt != nil {
		t.Fatal("a route before the statement was ever prepared")
	}
	if err := s.Exec(ctx, insert, 1, "x", 2); err != nil {
		t.Fatal(err)
	}
	rt := s.routeFor(insert, []any{1, "x", 3})
	if rt == nil || rt.keyspace != "caduceus" || rt.table != "routed" {
		t.Fatalf("route after the first run: %+v", rt)
	}
	targets := s.candidates(rt)
	if len(targets) == 0 || !targets[0].hasToken {
		t.Fatalf("the first candidate is not a replica: %+v", targets)
	}
}

func TestLiveTracing(t *testing.T) {
	s := liveSession(t)
	ctx := t.Context()
	for _, q := range []string{
		"DROP TABLE IF EXISTS traced",
		"CREATE TABLE traced (id int PRIMARY KEY, v text)",
		"INSERT INTO traced (id, v) VALUES (1, 'one')",
	} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	it := s.Query(ctx, "SELECT v FROM traced WHERE id = ?", 1, WithTracing())
	for it.Next() {
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	id := it.TraceID()
	if id == (UUID{}) {
		t.Fatal("no trace ID")
	}
	tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	tr, err := s.Trace(tctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if tr.Coordinator == nil || tr.Duration <= 0 || len(tr.Events) == 0 || tr.Request == "" {
		t.Fatalf("trace: %+v", tr)
	}
	t.Logf("%s: %d events in %v", tr.Request, len(tr.Events), tr.Duration)
}

// TestLiveShardAware checks, on ScyllaDB, that the session keeps a
// connection to each shard of the node and sends each request to the shard
// that owns its partition, as the trace of each says.
func TestLiveShardAware(t *testing.T) {
	s := liveSession(t)
	ctx := t.Context()
	sh := nodeSharding(t, s)
	if sh == nil {
		t.Skip("not ScyllaDB")
	}
	if sh.shards < 2 {
		t.Skip("the node has one shard")
	}
	for _, q := range []string{
		"DROP TABLE IF EXISTS sharded",
		"CREATE TABLE sharded (id int PRIMARY KEY, v int)",
	} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	const sel = "SELECT v FROM sharded WHERE id = ?"
	// Prepare, then let the pool fill every shard.
	_ = s.QueryRow(ctx, sel, 0).Scan(new(int))
	deadline := time.Now().Add(30 * time.Second)
	for {
		covered := true
		s.mu.RLock()
		for _, h := range s.hosts {
			h.mu.Lock()
			if h.sharding != nil && h.missingShard() >= 0 {
				covered = false
			}
			h.mu.Unlock()
		}
		s.mu.RUnlock()
		if covered {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the pool does not reach every shard")
		}
		_ = s.QueryRow(ctx, sel, 0).Scan(new(int))
		time.Sleep(100 * time.Millisecond)
	}
	seen := map[int]bool{}
	for id := range 16 {
		it := s.Query(ctx, sel, id, WithTracing())
		for it.Next() {
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}
		tctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		tr, err := s.Trace(tctx, it.TraceID())
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		want := sh.shardOf(murmur3Token(must(encode(&Type{ID: TypeInt}, id))))
		seen[want] = true
		for _, e := range tr.Events {
			if !strings.HasPrefix(e.Thread, "shard ") {
				continue
			}
			if e.Thread != fmt.Sprint("shard ", want) {
				t.Fatalf("id %d, which shard %d owns, was served by %s: %s", id, want, e.Thread, e.Activity)
			}
		}
	}
	if len(seen) < 2 {
		t.Fatalf("16 keys all on one shard: %v", seen)
	}
}

// TestLiveTablets checks, on ScyllaDB with tablets, that the session
// learns where tablets are from the payload a misrouted request returns.
func TestLiveTablets(t *testing.T) {
	s := liveSession(t)
	ctx := t.Context()
	if nodeSharding(t, s) == nil {
		t.Skip("not ScyllaDB")
	}
	c := s.control.Load()
	if !c.tablets {
		t.Skip("no tablets on this ScyllaDB")
	}
	if err := s.Exec(ctx, "CREATE KEYSPACE IF NOT EXISTS caduceus_tablets WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true, 'initial': 8}"); err != nil {
		t.Skipf("tablets: %v", err)
	}
	for _, q := range []string{
		"DROP TABLE IF EXISTS caduceus_tablets.t",
		"CREATE TABLE caduceus_tablets.t (id int PRIMARY KEY, v int)",
	} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for id := range 64 {
		if err := s.Exec(ctx, "INSERT INTO caduceus_tablets.t (id, v) VALUES (?, ?)", id, id); err != nil {
			t.Fatal(err)
		}
	}
	s.tablets.mu.RLock()
	learnt := len(s.tablets.m[tableKey("caduceus_tablets", "t")])
	s.tablets.mu.RUnlock()
	if learnt == 0 {
		t.Fatal("no tablet learnt")
	}
	for id := range 64 {
		var v int
		if err := s.QueryRow(ctx, "SELECT v FROM caduceus_tablets.t WHERE id = ?", id).Scan(&v); err != nil || v != id {
			t.Fatalf("id %d: %d, %v", id, v, err)
		}
	}
	t.Logf("%d tablets learnt", learnt)
	if err := s.Exec(ctx, "DROP KEYSPACE caduceus_tablets"); err != nil {
		t.Fatal(err)
	}
}

func TestLiveLWTMarked(t *testing.T) {
	s := liveSession(t)
	ctx := t.Context()
	if nodeSharding(t, s) == nil {
		t.Skip("not ScyllaDB")
	}
	for _, q := range []string{
		"DROP TABLE IF EXISTS lwt",
		"CREATE TABLE lwt (id int PRIMARY KEY, v int)",
	} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	const cas = "INSERT INTO lwt (id, v) VALUES (?, ?) IF NOT EXISTS"
	if err := s.Exec(ctx, cas, 1, 1); err != nil {
		t.Fatal(err)
	}
	if rt := s.routeFor(cas, []any{2, 2}); rt == nil || !rt.lwt {
		t.Fatalf("a lightweight transaction's route: %+v", rt)
	}
	if rt := s.routeFor("SELECT v FROM lwt WHERE id = ?", []any{1}); rt != nil && rt.lwt {
		t.Fatal("a read is marked a lightweight transaction")
	}
}

func nodeSharding(t *testing.T, s *Session) *sharding {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	candidates := s.candidates(nil)
	if len(candidates) == 0 {
		return nil
	}
	tg := candidates[0]
	if _, err := s.conn(ctx, tg); err != nil {
		t.Fatal(err)
	}
	tg.h.mu.Lock()
	defer tg.h.mu.Unlock()
	return tg.h.sharding
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
