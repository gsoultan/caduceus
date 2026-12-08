// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// pieceConn records what is written to it and how many writes it took.
type pieceConn struct {
	net.Conn
	buf    bytes.Buffer
	writes int
}

func (c *pieceConn) Write(p []byte) (int, error) {
	c.writes++
	return c.buf.Write(p)
}

// encoded is what w sends.
func encoded(t *testing.T, w *cmdBuf) (string, int) {
	t.Helper()
	var c pieceConn
	if err := w.writeTo(&c); err != nil {
		t.Fatal(err)
	}
	return c.buf.String(), c.writes
}

// bulk is s as a bulk string.
func bulk(s string) string { return "$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n" }

func TestLargeArgsAreNotCopied(t *testing.T) {
	big1 := strings.Repeat("a", bigArg)
	big2 := strings.Repeat("b", bigArg+7)
	var w cmdBuf
	if err := w.command([]any{"SET", "k", big1}); err != nil {
		t.Fatal(err)
	}
	_ = w.command([]any{"MSET", big2, "x", "y", big1})
	if len(w.b) > 3*bigHead+200 {
		t.Fatalf("the large strings were copied: %d bytes", len(w.b))
	}
	want := "*3\r\n" + bulk("SET") + bulk("k") + bulk(big1) +
		"*5\r\n" + bulk("MSET") + bulk(big2) + bulk("x") + bulk("y") + bulk(big1)
	got, writes := encoded(t, &w)
	if got != want {
		t.Fatal("the commands are not what was asked")
	}
	if writes != 7 {
		t.Errorf("%d writes, want 7: one before and after each large string", writes)
	}

	// A string parameter's string is copied, lest keys escape.
	w.reset()
	w.strings("SET", "k", big1)
	if len(w.big) != 0 {
		t.Error("strings held on to a string")
	}

	// A []byte is copied: its caller may change it.
	w.reset()
	_ = w.command([]any{"SET", "k", []byte(big1)})
	if len(w.big) != 0 || len(w.b) < bigArg {
		t.Error("a large []byte was not copied")
	}
	if got, _ := encoded(t, &w); got != "*3\r\n"+bulk("SET")+bulk("k")+bulk(big1) {
		t.Error("the []byte command is not what was asked")
	}
}

func TestLargeArgsCutAndTruncate(t *testing.T) {
	big := strings.Repeat("z", bigArg)
	var w cmdBuf
	_ = w.command([]any{"SET", "a", big})
	mid := len(w.b)
	_ = w.command([]any{"SET", "b", big + "1"})
	end := len(w.b)
	_ = w.command([]any{"SET", "c", big + "22"})

	// Cut the middle command, as a withdrawn call is.
	w.cut(mid, end)
	want := "*3\r\n" + bulk("SET") + bulk("a") + bulk(big) + "*3\r\n" + bulk("SET") + bulk("c") + bulk(big+"22")
	if got, _ := encoded(t, &w); got != want {
		t.Fatal("cut left the wrong commands")
	}

	// Truncate back to the first, as a command that fails to encode is.
	w.truncate(mid)
	if got, _ := encoded(t, &w); got != "*3\r\n"+bulk("SET")+bulk("a")+bulk(big) {
		t.Fatal("truncate left the wrong commands")
	}
	if len(w.big) != 1 {
		t.Fatalf("%d large strings held, want 1", len(w.big))
	}

	// Added to another buffer, as a Batch's commands are.
	var o cmdBuf
	o.strings("PING")
	o.add(&w)
	if got, _ := encoded(t, &o); got != "*1\r\n"+bulk("PING")+"*3\r\n"+bulk("SET")+bulk("a")+bulk(big) {
		t.Fatal("add left the wrong commands")
	}

	w.reset()
	if len(w.b) != 0 || len(w.big) != 0 || cap(w.big) == 0 || w.big[:1][0].s != "" {
		t.Error("reset kept a string")
	}
}

func TestLargeBulkReply(t *testing.T) {
	for _, n := range []int{maxLine - 2, maxLine - 1, maxLine, maxLine + 1, 3*maxLine + 5, 1 << 20} {
		value := strings.Repeat("q", n)
		// The reply is followed by another, which must be left for the next
		// read, and comes in small pieces, as a slow network sends it.
		in := bulk(value) + "+OK\r\n"
		r := reader{r: bufio.NewReaderSize(io.MultiReader(chunks(in, 1000)...), maxLine)}
		v, err := r.reply()
		if err != nil || v != value {
			t.Fatalf("%d bytes: %d bytes read, %v", n, len(v.(string)), err)
		}
		if v, err := r.reply(); v != "OK" || err != nil {
			t.Fatalf("%d bytes: the reply after = %v, %v", n, v, err)
		}
	}
	// Short, or without its CRLF.
	for _, in := range []string{"$100000\r\n" + strings.Repeat("x", 99999), "$100000\r\n" + strings.Repeat("x", 100000) + "XY"} {
		if _, err := read(in); err == nil {
			t.Error("a bad large bulk string was read")
		}
	}
}

// chunks splits s into readers of at most n bytes each.
func chunks(s string, n int) []io.Reader {
	var rs []io.Reader
	for len(s) > 0 {
		k := min(n, len(s))
		rs = append(rs, strings.NewReader(s[:k]))
		s = s[k:]
	}
	return rs
}

func TestLiveLargeValues(t *testing.T) {
	for _, multiplex := range []int{-1, 2} {
		t.Run("multiplex="+strconv.Itoa(multiplex), func(t *testing.T) {
			c := liveClient(t, func(c *Config) { c.Multiplex = multiplex })
			ctx := t.Context()
			k := key(t, "big")
			t.Cleanup(func() { c.Del(context.Background(), k, k+"1", k+"2") })
			// Many callers at once, so that the shared connections carry
			// large values among small commands.
			var wg sync.WaitGroup
			for i := range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					value := strings.Repeat(strconv.Itoa(i), bigArg*(i+1)+i)
					kk := k + strconv.Itoa(i%3)
					for range 5 {
						if err := c.Set(ctx, kk+":"+strconv.Itoa(i), value, time.Minute); err != nil {
							t.Error(err)
							return
						}
						if got, err := c.Get(ctx, kk+":"+strconv.Itoa(i)); err != nil || got != value {
							t.Errorf("caller %d: %d bytes back, %v", i, len(got), err)
							return
						}
						if _, err := c.Do(ctx, "SET", kk+":small", "x"); err != nil {
							t.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
			var b Batch
			value := strings.Repeat("B", 3*bigArg)
			b.Strings("SET", k, value)
			b.Do("GET", k)
			replies, err := c.Exec(ctx, &b)
			if err != nil || len(replies) != 2 || replies[1] != value {
				t.Fatalf("batch: %v", err)
			}
			for i := range 8 {
				c.Del(context.Background(), k+strconv.Itoa(i%3)+":"+strconv.Itoa(i))
			}
		})
	}
}
