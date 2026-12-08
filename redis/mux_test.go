// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// busyClient makes a client whose commands share connections even from one
// goroutine: another caller is always counted in flight.
func busyClient(t *testing.T, config *Config) *Client {
	t.Helper()
	c, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	c.busy.Add(1)
	t.Cleanup(c.Close)
	return c
}

func TestSharedReplies(t *testing.T) {
	config := server(t, func(n int) string {
		switch n {
		case 0:
			// A push before the reply is set aside.
			return ">2\r\n+invalidate\r\n*1\r\n$1\r\nk\r\n$5\r\nhello\r\n"
		case 1:
			return "-WRONGTYPE wrong\r\n"
		case 2:
			return "%1\r\n+a\r\n:1\r\n"
		}
		return "+OK\r\n"
	})
	config.Multiplex = 1
	c := busyClient(t, config)
	ctx := t.Context()
	if v, err := c.Get(ctx, "k"); err != nil || v != "hello" {
		t.Fatalf("Get = %q, %v", v, err)
	}
	var e *Error
	if _, err := c.Do(ctx, "GET", "k"); !errors.As(err, &e) || e.Kind != "WRONGTYPE" {
		t.Fatalf("error reply = %v", err)
	}
	if m, err := c.HGetAll(ctx, "h"); err != nil || m["a"] != "1" {
		t.Fatalf("HGetAll = %v, %v", m, err)
	}
	// An argument that cannot be sent fails alone; nothing is written.
	if _, err := c.Do(ctx, "SET", "k", nil); err == nil {
		t.Fatal("a nil argument was sent")
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("after a bad argument: %v", err)
	}
	var b Batch
	b.Strings("SET", "a", "1")
	b.Do("SET", "b", 2)
	if replies, err := c.Exec(ctx, &b); err != nil || len(replies) != 2 || replies[1] != "OK" {
		t.Fatalf("Exec = %v, %v", replies, err)
	}
}

func TestSharedStuckServer(t *testing.T) {
	old := stallGrace
	stallGrace = 100 * time.Millisecond
	t.Cleanup(func() { stallGrace = old })

	// The server answers HELLO, and nothing after on its first
	// connection.
	var dials atomic.Int32
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			n := dials.Add(1)
			go func() {
				defer conn.Close()
				r := reader{r: bufio.NewReader(conn)}
				for {
					if _, err := r.reply(); err != nil {
						return
					}
					if n == 1 {
						continue
					}
					if _, err := conn.Write([]byte("+PONG\r\n")); err != nil {
						return
					}
				}
			}()
		}
	}()
	c := busyClient(t, &Config{Address: l.Addr().String(), Protocol: 2, Multiplex: 1})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := c.Ping(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stuck Ping = %v", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("a stuck server held the caller %v", d)
	}
	// The stuck connection is closed after stallGrace, and the next
	// command gets a new one.
	deadline := time.Now().Add(5 * time.Second)
	for {
		err := c.Ping(t.Context())
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never recovered: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if dials.Load() < 2 {
		t.Errorf("%d connections", dials.Load())
	}
}

func TestSharedClose(t *testing.T) {
	config := server(t, func(n int) string {
		if n == 0 {
			return "+PONG\r\n"
		}
		return "" // never answers
	})
	config.Multiplex = 1
	c, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	c.busy.Add(1)
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 8)
	for range 8 {
		go func() { errs <- c.Ping(context.Background()) }()
	}
	time.Sleep(50 * time.Millisecond)
	c.Close()
	for range 8 {
		if err := <-errs; !errors.Is(err, ErrClosed) {
			t.Errorf("waiting through Close = %v", err)
		}
	}
	if err := c.Ping(t.Context()); !errors.Is(err, ErrClosed) {
		t.Errorf("after Close = %v", err)
	}
}

// TestLiveSharedStress has many goroutines write and read keys of their own
// through shared connections, some giving up part way, and checks that every
// reply is the one its caller asked for.
func TestLiveSharedStress(t *testing.T) {
	for _, tc := range []struct{ multiplex, proto int }{{1, 3}, {2, 3}, {4, 3}, {2, 2}} {
		multiplex := tc.multiplex
		t.Run(fmt.Sprintf("multiplex%d/RESP%d", multiplex, tc.proto), func(t *testing.T) {
			c := liveClient(t, func(c *Config) { c.Multiplex = multiplex; c.Protocol = tc.proto; c.Limits.MaxConns = 4 })
			prefix := key(t, "")
			var wg sync.WaitGroup
			for g := range 32 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rng := rand.New(rand.NewPCG(uint64(g), 1))
					k := prefix + strconv.Itoa(g)
					defer c.Del(context.Background(), k, k+"h", k+":abandoned", k+":abandonedh")
					var b Batch
					for i := range 300 {
						v := strconv.Itoa(g*1000000 + i)
						ctx := t.Context()
						var cancel context.CancelFunc = func() {}
						k := k
						if rng.IntN(10) == 0 {
							// Some give up at once, some part way. A
							// command given up on after it was sent may
							// still run, later than those after it on
							// other connections, so these use keys of their
							// own.
							ctx, cancel = context.WithTimeout(ctx, time.Duration(rng.IntN(200))*time.Microsecond)
							k += ":abandoned"
						}
						switch i % 4 {
						case 0:
							if err := c.Set(ctx, k, v, time.Minute); err != nil && !gaveUp(ctx, err) {
								t.Error(err)
							}
						case 1:
							b.Reset()
							b.Strings("SET", k, v)
							b.Strings("GET", k)
							replies, err := c.Exec(ctx, &b)
							if err == nil && len(replies) != 2 {
								t.Errorf("batch replies = %#v", replies)
							} else if err == nil && replies[1] != v {
								t.Errorf("batch GET = %v, want %s", replies[1], v)
							} else if err != nil && !gaveUp(ctx, err) {
								t.Error(err)
							}
						case 2:
							if _, err := c.HSet(ctx, k+"h", "f", v); err != nil {
								if !gaveUp(ctx, err) {
									t.Error(err)
								}
								break
							}
							if m, err := c.HGetAll(ctx, k+"h"); err == nil && m["f"] != v {
								t.Errorf("HGetAll = %v, want %s", m, v)
							} else if err != nil && !gaveUp(ctx, err) {
								t.Error(err)
							}
						case 3:
							if _, err := c.Pipeline(ctx, [][]any{{"SET", k, v}, {"INCR", k}}); err != nil {
								if !gaveUp(ctx, err) {
									t.Error(err)
								}
								break
							}
							want, _ := strconv.Atoi(v)
							if got, err := c.Get(ctx, k); err == nil && got != strconv.Itoa(want+1) {
								t.Errorf("Get = %s, want %d", got, want+1)
							} else if err != nil && !gaveUp(ctx, err) {
								t.Error(err)
							}
						}
						cancel()
					}
				}()
			}
			wg.Wait()
		})
	}
}

// gaveUp reports whether err is ctx's ending. A deadline can show on the
// socket a moment before the context reports it.
func gaveUp(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded)
}
