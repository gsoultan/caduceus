// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"bufio"
	"context"
	"errors"
	"math"
	"math/big"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

func read(s string) (any, error) {
	r := reader{r: bufio.NewReaderSize(strings.NewReader(s), maxLine)}
	return r.reply()
}

func TestReplies(t *testing.T) {
	bn, _ := new(big.Int).SetString("3492890328409238509324850943850943825024385", 10)
	for in, want := range map[string]any{
		"+OK\r\n":            "OK",
		"-ERR bad thing\r\n": &Error{Kind: "ERR", Message: "bad thing"},
		"-NOAUTH\r\n":        &Error{Kind: "NOAUTH"},
		":-42\r\n":           int64(-42),
		"$5\r\nhe\r\nl\r\n":  "he\r\nl",
		"$-1\r\n":            nil,
		"*-1\r\n":            nil,
		"_\r\n":              nil,
		"#t\r\n":             true,
		",1.5\r\n":           1.5,
		",-inf\r\n":          math.Inf(-1),
		"(3492890328409238509324850943850943825024385\r\n": bn,
		"!9\r\nSYNTAX no\r\n":                              &Error{Kind: "SYNTAX", Message: "no"},
		"=8\r\ntxt:Some\r\n":                               Verbatim{Format: "txt", Text: "Some"},
		"*2\r\n:1\r\n*1\r\n+x\r\n":                         []any{int64(1), []any{"x"}},
		"~1\r\n+a\r\n":                                     []any{"a"},
		"%2\r\n+a\r\n:1\r\n:2\r\n_\r\n":                    Map{"a": int64(1), "2": nil},
		"|1\r\n+ttl\r\n:3\r\n+value\r\n":                   "value",
		">2\r\n+invalidate\r\n*0\r\n":                      Push{"invalidate", []any{}},
	} {
		got, err := read(in)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%q = %#v, %v; want %#v", in, got, err, want)
		}
	}
	if v, _ := read(",nan\r\n"); !math.IsNaN(v.(float64)) {
		t.Error("nan")
	}
}

func TestHostileReplies(t *testing.T) {
	for name, in := range map[string]string{
		"no crlf":       "+OK\n",
		"empty":         "\r\n",
		"unknown":       "?x\r\n",
		"bad int":       ":12a\r\n",
		"bad bool":      "#x\r\n",
		"huge bulk":     "$999999999999\r\n",
		"negative bulk": "$-2\r\n",
		"short bulk":    "$5\r\nab",
		"bulk no crlf":  "$2\r\nabXY",
		"huge array":    "*99999999999\r\n",
		"many small":    strings.Repeat("*1\r\n", 70) + ":1\r\n",
		"wide":          "*16777216\r\n*16777216\r\n",
		"huge map":      "%9000000\r\n",
		"long line":     "+" + strings.Repeat("x", maxLine) + "\r\n",
		"bad verbatim":  "=3\r\ntxt\r\n",
		"bad double":    ",x\r\n",
		"bad bignum":    "(1x\r\n",
	} {
		if _, err := read(in); err == nil {
			t.Errorf("%s was read", name)
		}
	}
}

func TestArgs(t *testing.T) {
	var w cmdBuf
	err := w.command([]any{"SET", []byte("k"), 42, uint8(7), 1.5, math.Inf(1), true, 3 * time.Second, time.Unix(5, 0)})
	if err != nil {
		t.Fatal(err)
	}
	b := w.b
	want := "*9\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\n42\r\n$1\r\n7\r\n$3\r\n1.5\r\n$4\r\n+inf\r\n$1\r\n1\r\n$1\r\n3\r\n$1\r\n5\r\n"
	if string(b) != want {
		t.Errorf("got %q", b)
	}
	for _, bad := range []any{nil, struct{}{}, map[string]int{}} {
		var w cmdBuf
		if err := w.command([]any{"X", bad}); err == nil {
			t.Errorf("%#v was sent", bad)
		}
	}
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("rediss://bob:p%40ss@cache.example:6380/3?protocol=2&client_name=app&pool_max_conns=7&connect_timeout=2s")
	if err != nil {
		t.Fatal(err)
	}
	if c.Address != "cache.example:6380" || c.User != "bob" || c.Password != "p@ss" || c.DB != 3 || c.Protocol != 2 ||
		c.ClientName != "app" || c.Limits.MaxConns != 7 || c.ConnectTimeout != 2*time.Second || c.TLS == nil || c.TLS.ServerName != "cache.example" {
		t.Errorf("got %+v", c)
	}
	if c, err := ParseConfig("redis://h?multiplex=-1"); err != nil || c.Multiplex != -1 {
		t.Errorf("multiplex: %+v, %v", c, err)
	}
	c, err = ParseConfig("redis://secret@h")
	if err != nil || c.User != "" || c.Password != "secret" || c.Address != "h:6379" || c.Protocol != 3 {
		t.Errorf("password only: %+v, %v", c, err)
	}
	c, err = ParseConfig("unix://:pw@/var/run/redis.sock?db=2")
	if err != nil || c.Network != "unix" || c.Address != "/var/run/redis.sock" || c.Password != "pw" || c.DB != 2 {
		t.Errorf("unix: %+v, %v", c, err)
	}
	for _, bad := range []string{"h:6379", "memcached://h", "redis://", "redis://h:0", "redis://h/x", "redis://h?protocol=4", "redis://h?x=1", "redis://h?pool_max_conns=0", "unix://relative", "redis://h?client_name=a%20b", "redis://%zz@h", "redis://h?multiplex=x"} {
		if _, err := ParseConfig(bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%s: %v", bad, err)
		}
	}
	if _, err := ParseConfig("redis://:hunter2@h?x=1"); strings.Contains(err.Error(), "hunter2") {
		t.Error("the error quotes the password")
	}
}

func TestParseSearch(t *testing.T) {
	total, docs, err := parseSearch([]any{int64(2), "a", []any{"t", "x"}, "b", []any{}})
	if err != nil || total != 2 || len(docs) != 2 || docs[0].Fields["t"] != "x" || docs[1].ID != "b" {
		t.Errorf("RESP2 = %d %+v %v", total, docs, err)
	}
	total, docs, err = parseSearch(Map{"total_results": int64(1), "results": []any{Map{"id": "a", "extra_attributes": Map{"t": "x"}}}})
	if err != nil || total != 1 || docs[0].Fields["t"] != "x" {
		t.Errorf("RESP3 = %d %+v %v", total, docs, err)
	}
	for _, bad := range []any{"x", []any{}, []any{"x"}, []any{int64(1), []any{}}, []any{int64(1), "a", []any{"odd"}}, Map{"total_results": "x"}, Map{"total_results": int64(1), "results": []any{"x"}}} {
		if _, _, err := parseSearch(bad); err == nil {
			t.Errorf("%#v was parsed", bad)
		}
	}
}

// server is a fake Redis that answers every command with reply.
func server(t *testing.T, reply func(n int) string) *Config {
	t.Helper()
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
			go func() {
				defer conn.Close()
				r := reader{r: bufio.NewReader(conn)}
				for n := 0; ; n++ {
					if _, err := r.reply(); err != nil {
						return
					}
					if _, err := conn.Write([]byte(reply(n))); err != nil {
						return
					}
				}
			}()
		}
	}()
	return &Config{Address: l.Addr().String(), Protocol: 2}
}

func TestBrokenConnectionIsReplaced(t *testing.T) {
	// On the pool's one connection, and on one shared connection.
	for _, multiplex := range []int{-1, 1} {
		config := server(t, func(n int) string {
			if n == 1 {
				return "?garbage\r\n"
			}
			return "+PONG\r\n"
		})
		config.Limits.MaxConns = 1
		config.Multiplex = multiplex
		c, err := NewClient(config)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if err := c.Ping(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := c.Ping(t.Context()); !errors.Is(err, ErrProtocol) {
			t.Fatalf("multiplex %d: garbage = %v", multiplex, err)
		}
		if err := c.Ping(t.Context()); err != nil {
			t.Fatalf("multiplex %d: after garbage: %v", multiplex, err)
		}
	}
}

func TestSilentServer(t *testing.T) {
	config := server(t, func(n int) string { return "" })
	conn, err := Connect(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(t.Context())
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := conn.Ping(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	if err := conn.Ping(t.Context()); !errors.Is(err, ErrClosed) {
		t.Errorf("after an interrupted command: %v", err)
	}
}

func FuzzReply(f *testing.F) {
	for _, s := range []string{"*2\r\n:1\r\n%1\r\n+a\r\n$1\r\nb\r\n", "=8\r\ntxt:Some\r\n", "|1\r\n+a\r\n:1\r\n>1\r\n_\r\n", "(12\r\n"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		r := reader{r: bufio.NewReaderSize(strings.NewReader(s), 64)}
		for range 4 {
			v, err := r.reply()
			if err != nil {
				return
			}
			parseSearch(v)
			StringMap(v)
		}
		// The typed readers take the same input without panicking.
		for _, parse := range []parser{parseString, parseStringMap, parseStringSlice} {
			r := reader{r: bufio.NewReaderSize(strings.NewReader(s), 64)}
			for range 4 {
				if _, err := parse(&r); err != nil {
					break
				}
			}
		}
	})
}

func FuzzParseConfig(f *testing.F) {
	f.Add("redis://u:p@h:1/2?protocol=2&tls=insecure&pool_min_conns=1")
	f.Add("unix://:p@/tmp/r.sock?db=1")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err != nil {
			return
		}
		if cl, err := NewClient(c); err == nil {
			cl.Close()
		}
	})
}
