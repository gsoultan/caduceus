// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

func TestLivePubSub(t *testing.T) {
	for _, proto := range []int{2, 3} {
		t.Run(fmt.Sprint("RESP", proto), func(t *testing.T) {
			c := liveClient(t, func(c *Config) { c.Protocol = proto })
			ctx := t.Context()
			ch := key(t, "ch")
			ps, err := c.Subscribe(ctx, ch)
			if err != nil {
				t.Fatal(err)
			}
			defer ps.Close()
			// A Receive that times out with nothing come leaves the
			// PubSub working.
			short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			if _, err := ps.Receive(short); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("idle Receive = %v", err)
			}
			cancel()
			if err := ps.PSubscribe(ctx, ch+":*"); err != nil {
				t.Fatal(err)
			}
			// Wait for the pattern to be in place: PUBLISH counts
			// receivers.
			for deadline := time.Now().Add(5 * time.Second); ; {
				n, err := Int(c.Do(ctx, "PUBLISH", ch+":x", "probe"))
				if err != nil {
					t.Fatal(err)
				}
				if n == 1 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("pattern never subscribed")
				}
				time.Sleep(10 * time.Millisecond)
			}
			if _, err := c.Do(ctx, "PUBLISH", ch, "hello\r\n"); err != nil {
				t.Fatal(err)
			}
			var got []Message
			for len(got) < 2 {
				m, err := ps.Receive(ctx)
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, m)
			}
			if got[0] != (Message{Channel: ch + ":x", Pattern: ch + ":*", Payload: "probe"}) || got[1] != (Message{Channel: ch, Payload: "hello\r\n"}) {
				t.Errorf("messages = %+v", got)
			}
		})
	}
}

func drain(t *testing.T, src cdc.Source, n int) []cdc.Change {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var out []cdc.Change
	for len(out) < n {
		ch, err := src.Next(ctx)
		if err != nil {
			t.Fatalf("after %d changes: %v", len(out), err)
		}
		out = append(out, ch)
	}
	return out
}

func TestLiveStreamSource(t *testing.T) {
	for _, proto := range []int{2, 3} {
		t.Run(fmt.Sprint("RESP", proto), func(t *testing.T) {
			c := liveClient(t, func(c *Config) { c.Protocol = proto })
			ctx := t.Context()
			a, b := key(t, "a"), key(t, "b")
			t.Cleanup(func() { c.Del(context.Background(), a, b) })
			if _, err := c.Do(ctx, "XADD", a, "*", "before", "1"); err != nil {
				t.Fatal(err)
			}
			src, err := c.NewStreamSource(ctx, StreamOptions{Streams: []string{a, b}, Block: 100 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := src.(cdc.Acker); ok {
				t.Error("a source without a group is an Acker")
			}
			// Nothing yet: a read times out and the source goes on.
			for range 2 {
				if _, err := c.Do(ctx, "XADD", a, "*", "n", "1", "x", "y"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := c.Do(ctx, "XADD", b, "*", "n", "2"); err != nil {
				t.Fatal(err)
			}
			got := drain(t, src, 3)
			if got[0].Op != cdc.Insert || got[0].Table.Table != a || got[0].After["x"] != "y" || got[0].Key["id"] == nil || got[0].Committed.IsZero() {
				t.Errorf("first = %+v", got[0])
			}
			if got[2].Table.Table != b {
				t.Errorf("third = %+v", got[2])
			}
			src.Close(ctx)
			// Resuming after the first change reads the other two again.
			src, err = c.NewStreamSource(ctx, StreamOptions{Streams: []string{a, b}, Resume: got[0].Position})
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close(ctx)
			again := drain(t, src, 2)
			if again[0].Key["id"] != got[1].Key["id"] || again[1].Key["id"] != got[2].Key["id"] {
				t.Errorf("resumed = %v, %v", again[0].Key, again[1].Key)
			}
		})
	}
}

func TestLiveStreamGroup(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	st := key(t, "s")
	t.Cleanup(func() { c.Del(context.Background(), st) })
	opts := StreamOptions{Streams: []string{st}, Group: "g", Consumer: "c1", CreateGroup: true, Block: 100 * time.Millisecond}
	src, err := c.NewStreamSource(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		if _, err := c.Do(ctx, "XADD", st, "*", "i", i); err != nil {
			t.Fatal(err)
		}
	}
	got := drain(t, src, 4)
	acker := src.(cdc.Acker)
	// Acknowledge the first two; the last two come again to the same
	// consumer after a restart.
	if err := acker.Ack(ctx, got[1].Position); err != nil {
		t.Fatal(err)
	}
	src.Close(ctx)
	v, err := c.Do(ctx, "XPENDING", st, "g")
	if err != nil {
		t.Fatal(err)
	}
	if summary, ok := v.([]any); !ok || summary[0] != int64(2) {
		t.Errorf("pending = %#v", v)
	}
	src, err = c.NewStreamSource(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close(ctx)
	if _, err := c.Do(ctx, "XADD", st, "*", "i", 4); err != nil {
		t.Fatal(err)
	}
	again := drain(t, src, 3)
	if again[0].Key["id"] != got[2].Key["id"] || again[1].Key["id"] != got[3].Key["id"] || again[2].After["i"] != "4" {
		t.Errorf("after a restart: %v %v %v", again[0].Key, again[1].Key, again[2].After)
	}
	if err := src.(cdc.Acker).Ack(ctx, again[2].Position); err != nil {
		t.Fatal(err)
	}
	v, _ = c.Do(ctx, "XPENDING", st, "g")
	if summary, ok := v.([]any); !ok || summary[0] != int64(0) {
		t.Errorf("pending after Ack = %#v", v)
	}
}

func TestLiveKeyspaceSource(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	v, err := c.Do(ctx, "CONFIG", "GET", "notify-keyspace-events")
	if err != nil {
		t.Skipf("CONFIG: %v", err)
	}
	m, _ := StringMap(v)
	t.Cleanup(func() {
		c.Do(context.Background(), "CONFIG", "SET", "notify-keyspace-events", m["notify-keyspace-events"])
	})
	if _, err := c.Do(ctx, "CONFIG", "SET", "notify-keyspace-events", ""); err != nil {
		t.Fatal(err)
	}
	k := key(t, "k")
	if _, err := c.NewKeyspaceSource(ctx, KeyspaceOptions{Pattern: k + "*"}); err == nil {
		t.Error("a source with notifications off")
	}
	src, err := c.NewKeyspaceSource(ctx, KeyspaceOptions{Pattern: k + "*", Configure: "KA"})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close(ctx)
	if err := c.Set(ctx, k, "1", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := c.HSet(ctx, k+"h", "f", "v"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Del(ctx, k, k+"h"); err != nil {
		t.Fatal(err)
	}
	got := drain(t, src, 4)
	want := []struct {
		op    cdc.Op
		key   string
		event string
	}{{cdc.Update, k, "set"}, {cdc.Update, k + "h", "hset"}, {cdc.Delete, k, "del"}, {cdc.Delete, k + "h", "del"}}
	for i, w := range want {
		if got[i].Op != w.op || got[i].Key["key"] != w.key || got[i].Statement != w.event || got[i].Position != "" {
			t.Errorf("change %d = %+v, want %v", i, got[i], w)
		}
	}
}
