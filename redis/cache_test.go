// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestCacheFillAfterInvalidation(t *testing.T) {
	c := newCache(1<<20, time.Minute)
	gen := c.generation("k")
	c.invalidate([]any{"k"})
	c.fill("k", gen, "stale", false, -1)
	if _, ok := c.get("k"); ok {
		t.Fatal("a value read before an invalidation was cached")
	}
	gen = c.generation("k")
	c.fill("k", gen, "v", false, -1)
	if e, ok := c.get("k"); !ok || e.value != "v" {
		t.Fatalf("got %+v, %v", e, ok)
	}
	c.push(Push{"invalidate", []any{"k"}})
	if _, ok := c.get("k"); ok {
		t.Fatal("an invalidated key was served")
	}
	c.fill("a", c.generation("a"), "1", false, -1)
	c.push(Push{"invalidate", nil})
	if _, ok := c.get("a"); ok {
		t.Fatal("a flush left a key")
	}
}

func TestCacheExpiresAndEvicts(t *testing.T) {
	c := newCache(cacheShards*200, time.Minute)
	c.fill("k", c.generation("k"), "v", false, 1)
	time.Sleep(5 * time.Millisecond)
	if _, ok := c.get("k"); ok {
		t.Fatal("a key past its time to live was served")
	}
	c.fill("gone", c.generation("gone"), "v", false, 0)
	if _, ok := c.get("gone"); ok {
		t.Fatal("a key with no time left was cached")
	}
	for i := range 10000 {
		k := strconv.Itoa(i)
		c.fill(k, c.generation(k), "0123456789", false, -1)
	}
	st := (&Client{cache: c}).CacheStat()
	if st.Bytes > cacheShards*200 || st.Entries == 0 {
		t.Fatalf("the cache holds %d bytes in %d entries, more than its %d", st.Bytes, st.Entries, cacheShards*200)
	}
	c.fill("huge", c.generation("huge"), string(make([]byte, 1000)), false, -1)
	if _, ok := c.get("huge"); ok {
		t.Fatal("a value larger than a shard was cached")
	}
}

// eventually waits for cond, which an invalidation on its way makes true.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestLiveClientCache(t *testing.T) {
	c := liveClient(t, func(c *Config) { c.CacheSize = 1 << 20 })
	other := liveClient(t)
	ctx := t.Context()
	k := key(t, "c")
	t.Cleanup(func() { other.Del(context.Background(), k, k+"x", k+"e") })

	if err := other.SetString(ctx, k, "one", 0); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if v, err := c.GetCached(ctx, k); v != "one" || err != nil {
			t.Fatalf("GetCached = %q, %v", v, err)
		}
	}
	if c.cacheOff.Load() {
		t.Skip("the server does not track keys")
	}
	if st := c.CacheStat(); st.Misses != 1 || st.Entries != 1 {
		t.Fatalf("stat %+v: the reads after the first were not hits", st)
	}

	// Another client changes the key: the server says so.
	if err := other.SetString(ctx, k, "two", 0); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the change never reached the cache", func() bool {
		v, _ := c.GetCached(ctx, k)
		return v == "two"
	})

	// A missing key is cached as missing, until it is set.
	if _, err := c.GetCached(ctx, k+"x"); !errors.Is(err, ErrNil) {
		t.Fatalf("missing key: %v", err)
	}
	if err := other.SetString(ctx, k+"x", "now", 0); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a key set after it was missing stayed missing", func() bool {
		v, _ := c.GetCached(ctx, k+"x")
		return v == "now"
	})

	// A key's own time to live bounds its entry.
	if err := other.SetString(ctx, k+"e", "brief", 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if v, _ := c.GetCached(ctx, k+"e"); v != "brief" {
		t.Fatalf("got %q", v)
	}
	time.Sleep(80 * time.Millisecond)
	if _, err := c.GetCached(ctx, k+"e"); !errors.Is(err, ErrNil) {
		t.Fatalf("an expired key was served: %v", err)
	}

	// Losing a shared connection drops the cache.
	for i := range c.shared {
		if s := c.shared[i].Load(); s != nil {
			s.stop(&ConnError{Err: errors.New("test")})
		}
	}
	if st := c.CacheStat(); st.Entries != 0 {
		t.Fatalf("%d entries left after the connections failed", st.Entries)
	}
	if v, err := c.GetCached(ctx, k); v != "two" || err != nil {
		t.Fatalf("after the connections failed: %q, %v", v, err)
	}
}

// TestLiveClientCacheRace has readers and writers at the same keys: once
// the writers stop, every reader must see the last value written.
func TestLiveClientCacheRace(t *testing.T) {
	c := liveClient(t, func(c *Config) { c.CacheSize = 1 << 20 })
	w := liveClient(t)
	ctx := t.Context()
	k := key(t, "r")
	keys := []string{k + "0", k + "1", k + "2"}
	t.Cleanup(func() { w.Del(context.Background(), keys...) })
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				for _, kk := range keys {
					if _, err := c.GetCached(ctx, kk); err != nil && !errors.Is(err, ErrNil) {
						t.Error(err)
						return
					}
				}
			}
		}()
	}
	for i := range 300 {
		if err := w.SetString(ctx, keys[i%3], strconv.Itoa(i), 0); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	for j, kk := range keys {
		want := strconv.Itoa(297 + j)
		eventually(t, "a reader kept a stale value", func() bool {
			v, _ := c.GetCached(ctx, kk)
			return v == want
		})
	}
}
