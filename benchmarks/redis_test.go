// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package benchmarks

import (
	"context"
	"crypto/tls"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cadredis "github.com/gsoultan/caduceus/redis"
	goredis "github.com/redis/go-redis/v9"
	"github.com/redis/rueidis"
)

// caduceus/redis against redis/go-redis v9 and redis/rueidis, the two Redis
// clients Go programs use, over RESP3 with no client-side caching.
//
// Each reports, besides time and allocations, net-B/op: the bytes that went
// over the socket, both ways, per operation.
//
// REDIS_URL is a redis:// URL, such as redis://127.0.0.1:6379/0.

// countingConn counts the bytes a connection reads and writes.
type countingConn struct {
	net.Conn
	n *atomic.Int64
}

func (c countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.n.Add(int64(n))
	return n, err
}

func (c countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.n.Add(int64(n))
	return n, err
}

type redisClient struct {
	name string
	// bytes counts what went over the client's sockets.
	bytes *atomic.Int64
	get   func(ctx context.Context, key string) (string, error)
	set   func(ctx context.Context, key, value string) error
	// pipe sets each key to value in one round trip.
	pipe    func(ctx context.Context, keys []string, value string) error
	hgetall func(ctx context.Context, key string) (map[string]string, error)
	mget    func(ctx context.Context, keys []string) ([]string, error)
}

func redisClients(b *testing.B, poolSize int) []redisClient {
	b.Helper()
	u := os.Getenv("REDIS_URL")
	if u == "" {
		b.Skip("REDIS_URL not set")
	}
	ctx := b.Context()

	var clients []redisClient

	// caduceus
	{
		n := new(atomic.Int64)
		config, err := cadredis.ParseConfig(u)
		if err != nil {
			b.Fatal(err)
		}
		config.Limits.MaxConns = int32(poolSize)
		config.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return countingConn{c, n}, nil
		}
		c, err := cadredis.NewClient(config)
		if err != nil {
			b.Fatal(err)
		}
		if err := c.Ping(ctx); err != nil {
			b.Fatal(err)
		}
		b.Cleanup(c.Close)
		// One caller at a time runs the pipeline benchmark.
		batch := new(cadredis.Batch)
		clients = append(clients, redisClient{
			name:  "caduceus",
			bytes: n,
			get:   c.Get,
			set: func(ctx context.Context, key, value string) error {
				return c.SetString(ctx, key, value, 0)
			},
			pipe: func(ctx context.Context, keys []string, value string) error {
				batch.Reset()
				for _, k := range keys {
					batch.Strings("SET", k, value)
				}
				replies, err := c.Exec(ctx, batch)
				if err != nil {
					return err
				}
				for _, r := range replies {
					if e, ok := r.(*cadredis.Error); ok {
						return e
					}
				}
				return nil
			},
			hgetall: c.HGetAll,
			mget: func(ctx context.Context, keys []string) ([]string, error) {
				return c.MGet(ctx, keys...)
			},
		})
	}

	// go-redis
	{
		n := new(atomic.Int64)
		opts, err := goredis.ParseURL(u)
		if err != nil {
			b.Fatal(err)
		}
		opts.Protocol = 3
		opts.PoolSize = poolSize
		opts.MinIdleConns = 0
		opts.DisableIdentity = true
		opts.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return countingConn{c, n}, nil
		}
		c := goredis.NewClient(opts)
		if err := c.Ping(ctx).Err(); err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = c.Close() })
		clients = append(clients, redisClient{
			name:  "go-redis",
			bytes: n,
			get:   func(ctx context.Context, key string) (string, error) { return c.Get(ctx, key).Result() },
			set: func(ctx context.Context, key, value string) error {
				return c.Set(ctx, key, value, 0).Err()
			},
			pipe: func(ctx context.Context, keys []string, value string) error {
				p := c.Pipeline()
				for _, k := range keys {
					p.Set(ctx, k, value, 0)
				}
				_, err := p.Exec(ctx)
				return err
			},
			hgetall: func(ctx context.Context, key string) (map[string]string, error) {
				return c.HGetAll(ctx, key).Result()
			},
			mget: func(ctx context.Context, keys []string) ([]string, error) {
				vs, err := c.MGet(ctx, keys...).Result()
				if err != nil {
					return nil, err
				}
				out := make([]string, len(vs))
				for i, x := range vs {
					out[i], _ = x.(string)
				}
				return out, nil
			},
		})
	}

	// rueidis
	{
		n := new(atomic.Int64)
		opts, err := rueidis.ParseURL(u)
		if err != nil {
			b.Fatal(err)
		}
		opts.DisableCache = true
		opts.DialCtxFn = func(ctx context.Context, addr string, d *net.Dialer, _ *tls.Config) (net.Conn, error) {
			c, err := d.DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			return countingConn{c, n}, nil
		}
		c, err := rueidis.NewClient(opts)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(c.Close)
		clients = append(clients, redisClient{
			name:  "rueidis",
			bytes: n,
			get: func(ctx context.Context, key string) (string, error) {
				return c.Do(ctx, c.B().Get().Key(key).Build()).ToString()
			},
			set: func(ctx context.Context, key, value string) error {
				return c.Do(ctx, c.B().Set().Key(key).Value(value).Build()).Error()
			},
			pipe: func(ctx context.Context, keys []string, value string) error {
				cmds := make(rueidis.Commands, len(keys))
				for i, k := range keys {
					cmds[i] = c.B().Set().Key(k).Value(value).Build()
				}
				for _, r := range c.DoMulti(ctx, cmds...) {
					if err := r.Error(); err != nil {
						return err
					}
				}
				return nil
			},
			hgetall: func(ctx context.Context, key string) (map[string]string, error) {
				return c.Do(ctx, c.B().Hgetall().Key(key).Build()).AsStrMap()
			},
			mget: func(ctx context.Context, keys []string) ([]string, error) {
				return c.Do(ctx, c.B().Mget().Key(keys...).Build()).AsStrSlice()
			},
		})
	}
	return clients
}

func reportNet(b *testing.B, n *atomic.Int64, start int64) {
	b.ReportMetric(float64(n.Load()-start)/float64(b.N), "net-B/op")
}

// serverCPU is the CPU time the Redis server has used, user and system, in
// seconds, read on a connection of its own.
func serverCPU(b *testing.B) float64 {
	c, err := cadredis.Open(context.Background(), os.Getenv("REDIS_URL"))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	v, err := c.Do(context.Background(), "INFO", "cpu")
	if err != nil {
		b.Fatal(err)
	}
	info, _ := cadredis.String(v)
	var total float64
	for _, line := range strings.Split(info, "\r\n") {
		k, val, _ := strings.Cut(line, ":")
		if k == "used_cpu_user" || k == "used_cpu_sys" {
			f, _ := strconv.ParseFloat(val, 64)
			total += f
		}
	}
	return total
}

func benchRedis(b *testing.B, poolSize int, setup func(ctx context.Context, c redisClient), run func(b *testing.B, ctx context.Context, c redisClient)) {
	for _, c := range redisClients(b, poolSize) {
		b.Run(c.name, func(b *testing.B) {
			ctx := context.Background()
			if setup != nil {
				setup(ctx, c)
			}
			start := c.bytes.Load()
			cpu := serverCPU(b)
			clientCPU := processCPU()
			b.ReportAllocs()
			b.ResetTimer()
			run(b, ctx, c)
			b.StopTimer()
			// The client's own CPU time per operation, its background
			// goroutines' included: wall time is mostly the round trip.
			b.ReportMetric(float64(processCPU()-clientCPU)/float64(b.N), "client-ns/op")
			reportNet(b, c.bytes, start)
			// The server's CPU time per operation, which a client that
			// writes commands together saves the server too.
			b.ReportMetric((serverCPU(b)-cpu)*1e9/float64(b.N), "server-ns/op")
		})
	}
}

func BenchmarkRedisGet(b *testing.B) {
	const key = "caduceus:bench:get"
	benchRedis(b, 1, func(ctx context.Context, c redisClient) {
		if err := c.set(ctx, key, strings.Repeat("v", 64)); err != nil {
			b.Fatal(err)
		}
	}, func(b *testing.B, ctx context.Context, c redisClient) {
		for range b.N {
			if v, err := c.get(ctx, key); err != nil || len(v) != 64 {
				b.Fatal(v, err)
			}
		}
	})
}

func BenchmarkRedisSet(b *testing.B) { benchRedisSetSize(b, 64) }

func BenchmarkRedisSet256K(b *testing.B) { benchRedisSetSize(b, 256<<10) }

func BenchmarkRedisSet1M(b *testing.B) { benchRedisSetSize(b, 1<<20) }

// benchRedisSetSize writes a value of size bytes.
func benchRedisSetSize(b *testing.B, size int) {
	key := "caduceus:bench:set:" + strconv.Itoa(size)
	value := strings.Repeat("v", size)
	benchRedis(b, 1, nil, func(b *testing.B, ctx context.Context, c redisClient) {
		if size >= 1<<10 {
			b.SetBytes(int64(size))
		}
		for range b.N {
			if err := c.set(ctx, key, value); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkRedisGet16K(b *testing.B) { benchRedisGetSize(b, 16<<10) }

func BenchmarkRedisGet256K(b *testing.B) { benchRedisGetSize(b, 256<<10) }

func BenchmarkRedisGet1M(b *testing.B) { benchRedisGetSize(b, 1<<20) }

// benchRedisGetSize reads a value of size bytes, larger than a read buffer
// from 256 KiB on.
func benchRedisGetSize(b *testing.B, size int) {
	key := "caduceus:bench:get:" + strconv.Itoa(size)
	benchRedis(b, 1, func(ctx context.Context, c redisClient) {
		if err := c.set(ctx, key, strings.Repeat("v", size)); err != nil {
			b.Fatal(err)
		}
	}, func(b *testing.B, ctx context.Context, c redisClient) {
		b.SetBytes(int64(size))
		for range b.N {
			if v, err := c.get(ctx, key); err != nil || len(v) != size {
				b.Fatal(len(v), err)
			}
		}
	})
}

func BenchmarkRedisPipeline100(b *testing.B) {
	keys := make([]string, 100)
	for i := range keys {
		keys[i] = "caduceus:bench:pipe:" + strconv.Itoa(i)
	}
	value := strings.Repeat("v", 64)
	benchRedis(b, 1, nil, func(b *testing.B, ctx context.Context, c redisClient) {
		for range b.N {
			if err := c.pipe(ctx, keys, value); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkRedisMGet100(b *testing.B) {
	keys := make([]string, 100)
	for i := range keys {
		keys[i] = "caduceus:bench:pipe:" + strconv.Itoa(i)
	}
	value := strings.Repeat("v", 64)
	benchRedis(b, 1, func(ctx context.Context, c redisClient) {
		if err := c.pipe(ctx, keys, value); err != nil {
			b.Fatal(err)
		}
	}, func(b *testing.B, ctx context.Context, c redisClient) {
		for range b.N {
			if vs, err := c.mget(ctx, keys); err != nil || len(vs) != 100 || vs[99] != value {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkRedisHGetAll50(b *testing.B) {
	const key = "caduceus:bench:hash"
	if u := os.Getenv("REDIS_URL"); u != "" {
		c, err := cadredis.Open(b.Context(), u)
		if err != nil {
			b.Fatal(err)
		}
		args := []any{key}
		for i := range 50 {
			args = append(args, "field"+strconv.Itoa(i), strings.Repeat("v", 32))
		}
		if _, err := c.HSet(b.Context(), key, args[1:]...); err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
	benchRedis(b, 1, func(ctx context.Context, c redisClient) {
		_ = c // the hash is written once, below, for every client
	}, func(b *testing.B, ctx context.Context, c redisClient) {
		for range b.N {
			if m, err := c.hgetall(ctx, key); err != nil || len(m) != 50 {
				b.Fatal(len(m), err)
			}
		}
	})
}

// BenchmarkRedisGetParallel is many goroutines sharing one client, with a
// pool of 16 connections where the client pools.
func BenchmarkRedisGetParallel(b *testing.B) {
	const key = "caduceus:bench:get"
	benchRedis(b, 16, func(ctx context.Context, c redisClient) {
		if err := c.set(ctx, key, strings.Repeat("v", 64)); err != nil {
			b.Fatal(err)
		}
	}, func(b *testing.B, ctx context.Context, c redisClient) {
		b.SetParallelism(8)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if v, err := c.get(ctx, key); err != nil || len(v) != 64 {
					b.Error(v, err)
					return
				}
			}
		})
	})
}

// cachedClients are caduceus and rueidis with client-side caching on, and
// go-redis, which has none, reading as it does without.
func cachedClients(b *testing.B) []redisClient {
	b.Helper()
	u := os.Getenv("REDIS_URL")
	if u == "" {
		b.Skip("REDIS_URL not set")
	}
	var clients []redisClient
	{
		n := new(atomic.Int64)
		config, err := cadredis.ParseConfig(u)
		if err != nil {
			b.Fatal(err)
		}
		config.CacheSize = 64 << 20
		config.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return countingConn{c, n}, nil
		}
		c, err := cadredis.NewClient(config)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(c.Close)
		clients = append(clients, redisClient{name: "caduceus", bytes: n, get: c.GetCached,
			set: func(ctx context.Context, key, value string) error { return c.SetString(ctx, key, value, 0) }})
	}
	for _, c := range redisClients(b, 16) {
		if c.name == "go-redis" {
			clients = append(clients, c)
		}
	}
	{
		n := new(atomic.Int64)
		opts, err := rueidis.ParseURL(u)
		if err != nil {
			b.Fatal(err)
		}
		opts.CacheSizeEachConn = 64 << 20
		opts.DialCtxFn = func(ctx context.Context, addr string, d *net.Dialer, _ *tls.Config) (net.Conn, error) {
			c, err := d.DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			return countingConn{c, n}, nil
		}
		c, err := rueidis.NewClient(opts)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(c.Close)
		clients = append(clients, redisClient{name: "rueidis", bytes: n,
			get: func(ctx context.Context, key string) (string, error) {
				return c.DoCache(ctx, c.B().Get().Key(key).Cache(), time.Minute).ToString()
			},
			set: func(ctx context.Context, key, value string) error {
				return c.Do(ctx, c.B().Set().Key(key).Value(value).Build()).Error()
			}})
	}
	return clients
}

func benchCached(b *testing.B, run func(b *testing.B, ctx context.Context, c redisClient)) {
	const key = "caduceus:bench:cached"
	for _, c := range cachedClients(b) {
		b.Run(c.name, func(b *testing.B) {
			ctx := context.Background()
			if err := c.set(ctx, key, strings.Repeat("v", 64)); err != nil {
				b.Fatal(err)
			}
			start, cpu, clientCPU := c.bytes.Load(), serverCPU(b), processCPU()
			b.ReportAllocs()
			b.ResetTimer()
			run(b, ctx, c)
			b.StopTimer()
			b.ReportMetric(float64(processCPU()-clientCPU)/float64(b.N), "client-ns/op")
			reportNet(b, c.bytes, start)
			b.ReportMetric((serverCPU(b)-cpu)*1e9/float64(b.N), "server-ns/op")
		})
	}
}

// BenchmarkRedisGetCached reads one key again and again, from the
// client-side cache where the client has one.
func BenchmarkRedisGetCached(b *testing.B) {
	benchCached(b, func(b *testing.B, ctx context.Context, c redisClient) {
		for range b.N {
			if v, err := c.get(ctx, "caduceus:bench:cached"); err != nil || len(v) != 64 {
				b.Fatal(v, err)
			}
		}
	})
}

// BenchmarkRedisGetCachedParallel is the same from many goroutines.
func BenchmarkRedisGetCachedParallel(b *testing.B) {
	benchCached(b, func(b *testing.B, ctx context.Context, c redisClient) {
		b.SetParallelism(8)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if v, err := c.get(ctx, "caduceus:bench:cached"); err != nil || len(v) != 64 {
					b.Error(v, err)
					return
				}
			}
		})
	})
}
