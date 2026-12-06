// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// The live tests run against the server REDIS_URL names, such as
// redis://:pass@127.0.0.1:6379, a Redis Stack for the search tests, and are
// skipped without it.
func liveClient(t *testing.T, mod ...func(*Config)) *Client {
	t.Helper()
	u := os.Getenv("REDIS_URL")
	if u == "" {
		t.Skip("REDIS_URL not set")
	}
	config, err := ParseConfig(u)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range mod {
		m(config)
	}
	c, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatalf("Ping = %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func key(t *testing.T, suffix string) string {
	return fmt.Sprintf("caduceus:%s:%d:%s", t.Name(), time.Now().UnixNano(), suffix)
}

func TestLiveCommands(t *testing.T) {
	for _, proto := range []int{2, 3} {
		t.Run(fmt.Sprint("RESP", proto), func(t *testing.T) {
			c := liveClient(t, func(c *Config) { c.Protocol = proto; c.ClientName = "caduceus-test" })
			ctx := t.Context()
			// A server before Redis 6 speaks RESP2 whatever was asked.
			c.WithConn(ctx, func(conn *Conn) error { proto = conn.Protocol(); return nil })
			k := key(t, "s")
			t.Cleanup(func() { c.Del(context.Background(), k, k+"h", k+"z") })
			if err := c.Set(ctx, k, "héllo\r\n\x00", time.Minute); err != nil {
				t.Fatal(err)
			}
			if v, err := c.Get(ctx, k); err != nil || v != "héllo\r\n\x00" {
				t.Fatalf("Get = %q, %v", v, err)
			}
			if _, err := c.Get(ctx, k+"missing"); !errors.Is(err, ErrNil) {
				t.Errorf("missing = %v", err)
			}
			if n, err := c.HSet(ctx, k+"h", "a", 1, "b", 2.5, "c", []byte{0xff}); err != nil || n != 3 {
				t.Fatalf("HSet = %d, %v", n, err)
			}
			if m, err := c.HGetAll(ctx, k+"h"); err != nil || !reflect.DeepEqual(m, map[string]string{"a": "1", "b": "2.5", "c": "\xff"}) {
				t.Errorf("HGetAll = %q, %v", m, err)
			}
			if _, err := c.Do(ctx, "ZADD", k+"z", 1.5, "x", math.Inf(1), "y"); err != nil {
				t.Fatal(err)
			}
			v, err := c.Do(ctx, "ZSCORE", k+"z", "y")
			if proto == 3 {
				if f, ok := v.(float64); err != nil || !ok || !math.IsInf(f, 1) {
					t.Errorf("ZSCORE = %#v, %v", v, err)
				}
			} else if v != "inf" {
				t.Errorf("ZSCORE = %#v, %v", v, err)
			}
			_, err = c.Do(ctx, "INCR", k)
			var e *Error
			if !errors.As(err, &e) || e.Kind != "ERR" {
				t.Errorf("INCR a string: %#v", err)
			}
			replies, err := c.Pipeline(ctx, [][]any{{"SET", k, "1"}, {"INCRBY", k, 41}, {"HGET", k, "x"}, {"GET", k}})
			if err != nil {
				t.Fatal(err)
			}
			if replies[1] != int64(42) || replies[3] != "42" {
				t.Errorf("pipeline = %#v", replies)
			}
			if e, ok := replies[2].(*Error); !ok || e.Kind != "WRONGTYPE" {
				t.Errorf("pipeline error = %#v", replies[2])
			}
			if ok, err := c.Expire(ctx, k, time.Second); !ok || err != nil {
				t.Errorf("Expire = %v, %v", ok, err)
			}
			v, err = c.Do(ctx, "CLIENT", "GETNAME")
			if err != nil || v != "caduceus-test" {
				t.Errorf("name = %#v, %v", v, err)
			}
			if proto == 3 {
				v, _ = c.Do(ctx, "HELLO")
				if _, ok := v.(Map); !ok {
					t.Errorf("HELLO = %T", v)
				}
			}
		})
	}
}

func TestLiveBigAndDeep(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	k := key(t, "big")
	t.Cleanup(func() { c.Del(context.Background(), k, k+"l") })
	large := strings.Repeat("x", 3<<20)
	if err := c.Set(ctx, k, large, 0); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Get(ctx, k); err != nil || v != large {
		t.Fatalf("a 3 MiB value: %d bytes, %v", len(v), err)
	}
	args := []any{"RPUSH", k + "l"}
	for i := range 10000 {
		args = append(args, i)
	}
	if _, err := c.Do(ctx, args...); err != nil {
		t.Fatal(err)
	}
	v, err := c.Do(ctx, "LRANGE", k+"l", 0, -1)
	if items, ok := v.([]any); err != nil || !ok || len(items) != 10000 || items[9999] != "9999" {
		t.Fatalf("LRANGE = %d items, %v", len(v.([]any)), err)
	}
	v, err = c.Do(ctx, "EVAL", "return {1, {2, {3}}, 'x'}", 0)
	if err != nil || !reflect.DeepEqual(v, []any{int64(1), []any{int64(2), []any{int64(3)}}, "x"}) {
		t.Errorf("nested = %#v, %v", v, err)
	}
}

func TestLiveCancel(t *testing.T) {
	c := liveClient(t, func(c *Config) { c.Limits.MaxConns = 1 })
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	k := key(t, "list")
	start := time.Now()
	_, err := c.Do(ctx, "BLPOP", k, 5)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("BLPOP = %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("took %v", d)
	}
	// The pool's one connection was closed mid-reply; the next command
	// gets a new one.
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	cctx, cancel2 := context.WithCancel(t.Context())
	go func() { time.Sleep(100 * time.Millisecond); cancel2() }()
	if _, err := c.Do(cctx, "BLPOP", k, 5); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled BLPOP = %v", err)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestLiveConcurrent(t *testing.T) {
	c := liveClient(t, func(c *Config) { c.Limits.MaxConns = 4 })
	k := key(t, "n")
	t.Cleanup(func() { c.Del(context.Background(), k) })
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if _, err := c.Do(t.Context(), "INCR", k); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if v, _ := c.Get(t.Context(), k); v != "800" {
		t.Errorf("count = %s", v)
	}
	if s := c.Stat(); s.TotalConns() > 4 {
		t.Errorf("%d connections", s.TotalConns())
	}
}

func TestLiveAuth(t *testing.T) {
	c := liveClient(t)
	if c.config.Password == "" {
		t.Skip("REDIS_URL has no password")
	}
	for _, proto := range []int{2, 3} {
		config := *c.config
		config.Password = "caduceus-wrong-password"
		config.Protocol = proto
		_, err := Connect(t.Context(), &config)
		var e *Error
		if !errors.As(err, &e) || !(e.Kind == "WRONGPASS" || strings.Contains(e.Message, "invalid password")) {
			t.Errorf("RESP%d: %v", proto, err)
		}
		if err != nil && strings.Contains(err.Error(), config.Password) {
			t.Error("the error has the password")
		}
	}
}

func TestLiveVectorSearch(t *testing.T) {
	for _, proto := range []int{2, 3} {
		t.Run(fmt.Sprint("RESP", proto), func(t *testing.T) {
			c := liveClient(t, func(c *Config) { c.Protocol = proto })
			ctx := t.Context()
			if _, err := c.Do(ctx, "FT._LIST"); err != nil {
				t.Skipf("not Redis Stack: %v", err)
			}
			prefix := key(t, "")
			index := strings.NewReplacer(":", "_", "/", "_").Replace(prefix) + "idx"
			err := c.CreateIndex(ctx, IndexDef{Name: index, Prefixes: []string{prefix}, Schema: []SchemaField{
				{Name: "title", Type: "TEXT", Sortable: true},
				{Name: "genre", Type: "TAG"},
				{Name: "year", Type: "NUMERIC"},
				{Name: "v", Type: "VECTOR", Vector: &VectorField{Algorithm: "HNSW", Dim: 3, Distance: "L2", M: 8}},
			}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { c.DropIndex(context.Background(), index, true) })
			docs := []struct {
				title, genre string
				year         int
				v            []float32
			}{
				{"alpha", "drama", 2001, []float32{1, 0, 0}},
				{"beta", "comedy", 2005, []float32{0, 1, 0}},
				{"gamma", "drama", 2010, []float32{0.9, 0.1, 0}},
			}
			for i, d := range docs {
				if _, err := c.HSet(ctx, fmt.Sprintf("%s%d", prefix, i), "title", d.title, "genre", d.genre, "year", d.year, "v", VectorBytes(d.v)); err != nil {
					t.Fatal(err)
				}
			}
			names, err := c.Indexes(ctx)
			if err != nil || !contains(names, index) {
				t.Fatalf("Indexes = %v, %v", names, err)
			}
			hits, err := c.KNN(ctx, KNN{Index: index, Field: "v", Vector: []float32{1, 0, 0}, K: 2, Return: []string{"title"}})
			if err != nil {
				t.Fatal(err)
			}
			if len(hits) != 2 || hits[0].Fields["title"] != "alpha" || hits[0].Score != 0 || hits[1].Fields["title"] != "gamma" || hits[1].Score <= 0 {
				t.Fatalf("KNN = %+v", hits)
			}
			hits, err = c.KNN(ctx, KNN{Index: index, Field: "v", Vector: []float32{1, 0, 0}, K: 5, Filter: "@genre:{comedy}", EFRuntime: 20})
			if err != nil || len(hits) != 1 || hits[0].Fields["title"] != "beta" {
				t.Fatalf("filtered KNN = %+v, %v", hits, err)
			}
			if v, err := BytesVector([]byte(hits[0].Fields["v"])); err != nil || !reflect.DeepEqual(v, []float32{0, 1, 0}) {
				t.Errorf("vector back = %v, %v", v, err)
			}
			total, found, err := c.Search(ctx, index, "@year:[2004 +inf]", &SearchOptions{Return: []string{"title"}, SortBy: "title", Descending: true})
			if err != nil || total != 2 || len(found) != 2 || found[0].Fields["title"] != "gamma" {
				t.Fatalf("Search = %d %+v, %v", total, found, err)
			}
			if _, err := c.KNN(ctx, KNN{Index: index, Field: "v} @x", Vector: []float32{1}, K: 1}); err == nil {
				t.Error("a bad field name was accepted")
			}
			if _, _, err := c.Search(ctx, "caduceus_no_such_index", "*", nil); err == nil {
				t.Error("a missing index worked")
			}
		})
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
