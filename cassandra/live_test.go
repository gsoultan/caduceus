// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"errors"
	"math/big"
	"net"
	"os"
	"reflect"
	"testing"
	"time"
)

// The live tests run against the cluster CASSANDRA_URL names, Cassandra or
// ScyllaDB, and are skipped without it.

func liveSession(t testing.TB) *Session {
	t.Helper()
	url := os.Getenv("CASSANDRA_URL")
	if url == "" {
		t.Skip("CASSANDRA_URL not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s, err := Connect(ctx, url)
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

func TestLiveTypes(t *testing.T) {
	s := liveSession(t)
	ctx := t.Context()
	for _, q := range []string{
		"DROP TABLE IF EXISTS types",
		"CREATE TYPE IF NOT EXISTS address (street text, zip int)",
		`CREATE TABLE types (id uuid PRIMARY KEY, a ascii, b bigint, bl blob, bo boolean, de decimal, do double,
			f float, i int, ts timestamp, tu timeuuid, v varint, ip inet, d date, ti time, si smallint, tiny tinyint,
			du duration, l list<int>, se set<text>, m map<text, bigint>, ad frozen<address>, tup tuple<int, text>)`,
	} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	id := RandomUUID()
	ts := time.UnixMilli(1700000000123).UTC()
	tu := TimeUUID(time.Now())
	dec, _ := ParseDecimal("-12.345")
	big1, _ := new(big.Int).SetString("123456789012345678901234567890", 10)
	type address struct {
		Street string
		Zip    int
	}
	err := s.Exec(ctx, "INSERT INTO types (id, a, b, bl, bo, de, do, f, i, ts, tu, v, ip, d, ti, si, tiny, du, l, se, m, ad, tup) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
		id, "ascii", int64(1)<<40, []byte{1, 2, 3}, true, dec, 3.5, float32(1.25), 42, ts, tu, big1, net.ParseIP("192.168.0.1"),
		time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC), 13*time.Hour+time.Nanosecond, 300, -8, Duration{1, 2, 3},
		[]int{3, 1}, []string{"b", "a"}, map[string]int64{"k": 9}, address{"Main", 12345}, []any{7, "seven"})
	if err != nil {
		t.Fatal(err)
	}
	var (
		a     string
		b     int64
		bl    []byte
		bo    bool
		de    Decimal
		do    float64
		f     float32
		i     int
		gotTS time.Time
		gotTU UUID
		v     *big.Int
		ip    net.IP
		d     time.Time
		ti    time.Duration
		si    int16
		tiny  int8
		du    Duration
		l     []int
		se    []string
		m     map[string]int64
		ad    address
		tup   []any
	)
	err = s.QueryRow(ctx, "SELECT a, b, bl, bo, de, do, f, i, ts, tu, v, ip, d, ti, si, tiny, du, l, se, m, ad, tup FROM types WHERE id = ?", id).
		Scan(&a, &b, &bl, &bo, &de, &do, &f, &i, &gotTS, &gotTU, &v, &ip, &d, &ti, &si, &tiny, &du, &l, &se, &m, &ad, &tup)
	if err != nil {
		t.Fatal(err)
	}
	if a != "ascii" || b != 1<<40 || !reflect.DeepEqual(bl, []byte{1, 2, 3}) || !bo || de.String() != "-12.345" || do != 3.5 || f != 1.25 || i != 42 {
		t.Errorf("scalars: %v %v %v %v %v %v %v %v", a, b, bl, bo, de, do, f, i)
	}
	if !gotTS.Equal(ts) || gotTU != tu || v.Cmp(big1) != 0 || !ip.Equal(net.ParseIP("192.168.0.1")) || d.Format(time.DateOnly) != "2024-02-29" || ti != 13*time.Hour+time.Nanosecond || si != 300 || tiny != -8 || du != (Duration{1, 2, 3}) {
		t.Errorf("more: %v %v %v %v %v %v %v %v %v", gotTS, gotTU, v, ip, d, ti, si, tiny, du)
	}
	if !reflect.DeepEqual(l, []int{3, 1}) || !reflect.DeepEqual(se, []string{"a", "b"}) || m["k"] != 9 || ad != (address{"Main", 12345}) || !reflect.DeepEqual(tup, []any{int32(7), "seven"}) {
		t.Errorf("collections: %v %v %v %v %v", l, se, m, ad, tup)
	}
	// Nulls, and a value left unset rather than written as null.
	id2 := RandomUUID()
	if err := s.Exec(ctx, "INSERT INTO types (id, a, b) VALUES (?, ?, ?)", id2, nil, Unset); err != nil {
		t.Fatal(err)
	}
	var pa *string
	var anyB any
	if err := s.QueryRow(ctx, "SELECT a, b FROM types WHERE id = ?", id2).Scan(&pa, &anyB); err != nil || pa != nil || anyB != nil {
		t.Fatalf("nulls: %v %v %v", pa, anyB, err)
	}
	if err := s.QueryRow(ctx, "SELECT a FROM types WHERE id = ?", RandomUUID()).Scan(&a); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing row: %v", err)
	}
}

func TestLivePagingBatchLWT(t *testing.T) {
	s := liveSession(t)
	ctx := t.Context()
	for _, q := range []string{"DROP TABLE IF EXISTS pages", "CREATE TABLE pages (p int, c int, v text, PRIMARY KEY (p, c))"} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	b := &Batch{Type: UnloggedBatch}
	for c := range 25 {
		b.Add("INSERT INTO pages (p, c, v) VALUES (?, ?, ?)", 1, c, "x")
	}
	if err := s.ExecBatch(ctx, b); err != nil {
		t.Fatal(err)
	}
	it := s.Query(ctx, "SELECT c FROM pages WHERE p = ?", 1, WithPageSize(10))
	n := 0
	for it.Next() {
		var c int
		if err := it.Scan(&c); err != nil || c != n {
			t.Fatalf("row %d: %d %v", n, c, err)
		}
		n++
	}
	if err := it.Close(); err != nil || n != 25 {
		t.Fatalf("%d rows, %v", n, err)
	}
	// By hand: a page, then the next from its state.
	it = s.Query(ctx, "SELECT c FROM pages WHERE p = 1", WithPageSize(10), OnePage())
	n = 0
	for it.Next() {
		n++
	}
	state := it.PageState()
	if it.Close() != nil || n != 10 || state == nil {
		t.Fatalf("first page %d rows, state %x", n, state)
	}
	var first int
	if err := s.QueryRow(ctx, "SELECT c FROM pages WHERE p = 1", WithPageSize(10), WithPageState(state)).Scan(&first); err != nil || first != 10 {
		t.Fatalf("second page starts at %d: %v", first, err)
	}
	// A lightweight transaction reports whether it applied.
	m, err := func() (map[string]any, error) {
		it := s.Query(ctx, "INSERT INTO pages (p, c, v) VALUES (?, ?, ?) IF NOT EXISTS", 1, 0, "y")
		defer it.Close()
		if !it.Next() {
			return nil, it.Close()
		}
		return it.MapScan()
	}()
	if err != nil || m["[applied]"] != false || m["v"] != "x" {
		t.Fatalf("LWT: %v %v", m, err)
	}
	// The partitioner's token, computed here, matches the server's.
	for _, p := range []int{1, 2, 12345, -7} {
		var token int64
		if err := s.QueryRow(ctx, "SELECT token(p) FROM pages WHERE p = ? LIMIT 1", p).Scan(&token); err != nil && !errors.Is(err, ErrNotFound) {
			t.Fatal(err)
		}
		if err := s.Exec(ctx, "INSERT INTO pages (p, c, v) VALUES (?, 0, 'z')", p); err != nil {
			t.Fatal(err)
		}
		if err := s.QueryRow(ctx, "SELECT token(p) FROM pages WHERE p = ? LIMIT 1", p).Scan(&token); err != nil {
			t.Fatal(err)
		}
		key, _ := encode(&Type{ID: TypeInt}, p)
		if got := murmur3Token(key); got != token {
			t.Errorf("token(%d) = %d, computed %d", p, token, got)
		}
	}
}

func TestLiveErrors(t *testing.T) {
	s := liveSession(t)
	ctx := t.Context()
	var se *Error
	if err := s.Exec(ctx, "SELEC nonsense"); !errors.As(err, &se) || se.Code != ErrCodeSyntax {
		t.Fatalf("syntax: %v", err)
	}
	if err := s.Exec(ctx, "SELECT * FROM no_such_table WHERE x = ?", 1); !errors.As(err, &se) || se.Code != ErrCodeInvalid {
		t.Fatalf("invalid: %v", err)
	}
	if err := s.Exec(ctx, "CREATE TABLE IF NOT EXISTS errs (k int PRIMARY KEY, v text)"); err != nil {
		t.Fatal(err)
	}
	if err := s.Exec(ctx, "CREATE TABLE errs (k int PRIMARY KEY)"); !errors.As(err, &se) || se.Code != ErrCodeAlreadyExists || se.Table != "errs" {
		t.Fatalf("already exists: %v", err)
	}
	if err := s.Exec(ctx, "INSERT INTO errs (k, v) VALUES (?, ?)", "one", "v"); err == nil {
		t.Fatal("a string bound to an int")
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.Exec(cctx, "SELECT * FROM errs"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	// The session still works after the abandoned request.
	if err := s.Exec(ctx, "SELECT * FROM errs"); err != nil {
		t.Fatal(err)
	}
}

func TestLiveConcurrent(t *testing.T) {
	s := liveSession(t)
	ctx := t.Context()
	if err := s.Exec(ctx, "CREATE TABLE IF NOT EXISTS conc (k int PRIMARY KEY, v int)"); err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 200)
	for k := range 200 {
		go func() {
			if err := s.Exec(ctx, "INSERT INTO conc (k, v) VALUES (?, ?)", k, k*2); err != nil {
				errs <- err
				return
			}
			var v int
			if err := s.QueryRow(ctx, "SELECT v FROM conc WHERE k = ?", k).Scan(&v); err != nil {
				errs <- err
				return
			}
			if v != k*2 {
				errs <- errors.New("wrong value")
				return
			}
			errs <- nil
		}()
	}
	for range 200 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}
