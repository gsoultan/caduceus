// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"hash/maphash"
	"sync"
	"sync/atomic"
	"time"
)

// Client-side caching keeps string values the client has read, so that
// reading one again costs no round trip. Redis keeps it right: with
// CLIENT TRACKING ON OPTIN on every shared connection, a read made after
// CLIENT CACHING YES is remembered by the server, which, when the key
// changes, expires or is evicted, sends an invalidation on that same
// connection. A shared connection reads its replies and pushes in the order
// the server sent them, so a value is cached only if no invalidation came
// between its reply and the PTTL read after it; and should the connection
// fail, with it the server's tracking, the whole cache is dropped.

// cacheShards splits the cache so that callers on many cores do not
// contend for one lock.
const cacheShards = 64

// entryOverhead is what an entry costs besides its key and value, for the
// cache's size.
const entryOverhead = 64

type cacheEntry struct {
	value string
	// missing is a key that did not exist, cached too.
	missing bool
	// expires is when the entry stops being served, in nanoseconds of the
	// cache's clock.
	expires int64
}

// cacheShard is a part of the cache. Its entries are read without its
// lock, which only writers take.
type cacheShard struct {
	entries sync.Map // string to *cacheEntry
	mu      sync.Mutex
	// count and bytes are what entries holds.
	count, bytes int
	// gen counts the invalidations that reached the shard, so that a value
	// read before one of them is not cached after it.
	gen uint64
	_   [32]byte // keeps shards' locks off each other's cache lines
}

type cache struct {
	shards [cacheShards]cacheShard
	seed   maphash.Seed
	// limit is the bytes a shard may hold.
	limit int
	ttl   time.Duration
	start time.Time
	// misses counts GetCached's reads that the cache could not serve. Hits
	// are not counted: on many cores, a counter every hit adds to would
	// cost more than the hit.
	misses atomic.Int64
}

func newCache(size int, ttl time.Duration) *cache {
	c := &cache{seed: maphash.MakeSeed(), limit: max(size/cacheShards, 1), ttl: ttl, start: time.Now()}
	return c
}

// now is the cache's clock: monotonic nanoseconds since it was made.
func (c *cache) now() int64 { return int64(time.Since(c.start)) }

func (c *cache) shard(key string) *cacheShard {
	return &c.shards[maphash.String(c.seed, key)%cacheShards]
}

// get returns key's entry, if it is cached and not expired.
func (c *cache) get(key string) (*cacheEntry, bool) {
	v, ok := c.shard(key).entries.Load(key)
	if !ok {
		c.misses.Add(1)
		return nil, false
	}
	e := v.(*cacheEntry)
	if e.expires <= c.now() {
		c.misses.Add(1)
		return nil, false
	}
	return e, true
}

// generation is the shard's count of invalidations, taken when a value's
// reply is read.
func (c *cache) generation(key string) uint64 {
	s := c.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gen
}

// fill caches key's value, read when the shard's generation was gen, for
// as long as pttl, the key's own time to live in milliseconds, and the
// cache's allow; nothing is cached if an invalidation came since.
func (c *cache) fill(key string, gen uint64, value string, missing bool, pttl int64) {
	life := c.ttl
	if pttl >= 0 {
		life = min(life, time.Duration(pttl)*time.Millisecond)
	}
	if life <= 0 {
		return
	}
	size := len(key) + len(value) + entryOverhead
	if size > c.limit {
		return
	}
	s := c.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gen != gen {
		return
	}
	s.remove(key)
	if s.bytes+size > c.limit {
		// Make room: the map's order is unspecified, which makes this
		// arbitrary eviction.
		s.entries.Range(func(k, _ any) bool {
			s.remove(k.(string))
			return s.bytes+size > c.limit
		})
	}
	s.entries.Store(key, &cacheEntry{value: value, missing: missing, expires: c.now() + int64(life)})
	s.count++
	s.bytes += size
}

// remove drops key's entry, if any. The shard's lock is held.
func (s *cacheShard) remove(key string) {
	if v, ok := s.entries.LoadAndDelete(key); ok {
		s.count--
		s.bytes -= len(key) + len(v.(*cacheEntry).value) + entryOverhead
	}
}

// invalidate drops keys, which the server says changed.
func (c *cache) invalidate(keys []any) {
	for _, k := range keys {
		key, ok := k.(string)
		if !ok {
			continue
		}
		s := c.shard(key)
		s.mu.Lock()
		s.gen++
		s.remove(key)
		s.mu.Unlock()
	}
}

// clear drops everything: the server flushed its databases, or a shared
// connection, and the tracking of what was read on it, is gone.
func (c *cache) clear() {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		s.gen++
		s.entries.Clear()
		s.count, s.bytes = 0, 0
		s.mu.Unlock()
	}
}

// push handles a push message a shared connection read: an invalidation
// drops what it names, all of the cache if it names nothing.
func (c *cache) push(p Push) {
	if len(p) != 2 {
		return
	}
	if kind, _ := p[0].(string); kind != "invalidate" {
		return
	}
	if keys, ok := p[1].([]any); ok {
		c.invalidate(keys)
		return
	}
	c.clear()
}

// cacheFill is a GetCached miss in flight: CLIENT CACHING YES, GET and
// PTTL, whose replies the reader caches as it reads them.
type cacheFill struct {
	key string
	gen uint64
}

// CacheStat is how client-side caching has done.
type CacheStat struct {
	// Misses counts GetCached's reads the cache could not serve.
	Misses int64
	// Entries and Bytes are what the cache holds.
	Entries int
	Bytes   int
}

// CacheStat reports how the client-side cache has done; zero if it is off.
func (c *Client) CacheStat() CacheStat {
	ca := c.cache
	if ca == nil {
		return CacheStat{}
	}
	st := CacheStat{Misses: ca.misses.Load()}
	for i := range ca.shards {
		s := &ca.shards[i]
		s.mu.Lock()
		st.Entries += s.count
		st.Bytes += s.bytes
		s.mu.Unlock()
	}
	return st
}
