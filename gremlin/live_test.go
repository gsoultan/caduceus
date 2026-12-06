// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package gremlin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"strings"
	"testing"
	"time"
)

// The live tests run against the server GREMLIN_URL names, such as
// gremlin://127.0.0.1:8182/gremlin for JanusGraph or Gremlin Server.
func liveClient(t *testing.T, options string) (*Client, *Config, context.Context) {
	t.Helper()
	url := os.Getenv("GREMLIN_URL")
	if url == "" {
		t.Skip("GREMLIN_URL is not set")
	}
	if options != "" {
		if strings.Contains(url, "?") {
			url += "&" + options
		} else {
			url += "?" + options
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	cfg, err := ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	return c, cfg, ctx
}

func TestLiveGraph(t *testing.T) {
	c, _, ctx := liveClient(t, "")
	label := fmt.Sprintf("caduceus_%d", time.Now().UnixNano())
	defer c.Submit(context.WithoutCancel(ctx), "g.V().hasLabel(l).drop()", map[string]any{"l": label})
	name := "it's a \"name\" \\ ünï"
	when := time.Date(2024, 2, 29, 13, 14, 15, 123000000, time.UTC)
	res, err := c.Submit(ctx, `
		a = g.addV(l).property('name', n).property('age', age).property('score', score).property('active', active).property('when', when).next()
		b = g.addV(l).property('name', 'b').next()
		g.V(a).addE('knows').to(b).property('weight', w).iterate()
		a`, map[string]any{"l": label, "n": name, "age": 42, "score": 0.25, "active": true, "when": when, "w": 0.5})
	if err != nil {
		t.Fatal(err)
	}
	a, ok := res[0].(Vertex)
	if !ok || a.Label != label || a.ID == nil {
		t.Fatalf("%#v", res)
	}
	got, err := c.Submit(ctx, "g.V(vid).valueMap('name', 'age', 'score', 'active', 'when')", map[string]any{"vid": a.ID})
	if err != nil {
		t.Fatal(err)
	}
	m, ok := got[0].(map[any]any)
	if !ok {
		t.Fatalf("%#v", got)
	}
	first := func(k string) any {
		l, _ := m[k].([]any)
		if len(l) != 1 {
			t.Fatalf("%s: %#v", k, m[k])
		}
		return l[0]
	}
	if first("name") != name || fmt.Sprint(first("age")) != "42" || fmt.Sprint(first("score")) != "0.25" ||
		first("active") != true || first("when") != when {
		t.Fatalf("%#v", m)
	}
	edges, err := c.Submit(ctx, "g.V(vid).outE('knows')", map[string]any{"vid": a.ID})
	if err != nil {
		t.Fatal(err)
	}
	e, ok := edges[0].(Edge)
	if !ok || e.Label != "knows" || e.OutV != a.ID || e.OutVLabel != label {
		t.Fatalf("%#v", edges)
	}
	// An edge's id goes back as a binding, whatever its type.
	if n, err := c.Submit(ctx, "g.E(eid).count()", map[string]any{"eid": e.ID}); err != nil || fmt.Sprint(n) != "[1]" {
		t.Fatalf("%v %v", n, err)
	}
	paths, err := c.Submit(ctx, "g.V(vid).as('x').out('knows').as('y').path()", map[string]any{"vid": a.ID})
	if err != nil {
		t.Fatal(err)
	}
	if p, ok := paths[0].(Path); !ok || len(p.Objects) != 2 || p.Labels[0][0] != "x" {
		t.Fatalf("%#v", paths)
	}
	groups, err := c.Submit(ctx, "g.V().hasLabel(l).group().by('name').by(count())", map[string]any{"l": label})
	if err != nil {
		t.Fatal(err)
	}
	if g, ok := groups[0].(map[any]any); !ok || fmt.Sprint(g["b"]) != "1" {
		t.Fatalf("%#v", groups)
	}
}

func TestLiveTypes(t *testing.T) {
	c, _, ctx := liveClient(t, "")
	got, err := c.Submit(ctx, "[[1, 2L, 3.5f, 4.5d, 'x', new Date(0), 1G, 1.5G, (byte)3, (short)4, null, true]]", nil)
	if err != nil {
		t.Fatal(err)
	}
	row, ok := got[0].([]any)
	if !ok || len(row) != 12 {
		t.Fatalf("%#v", got)
	}
	want := []any{int32(1), int64(2), float32(3.5), 4.5, "x", time.UnixMilli(0).UTC(), nil, json.Number("1.5"), int8(3), int16(4), nil, true}
	for i, w := range want {
		if i == 6 {
			if b, ok := row[i].(*big.Int); !ok || b.Int64() != 1 {
				t.Errorf("%d: %#v", i, row[i])
			}
			continue
		}
		if row[i] != w {
			t.Errorf("%d: %#v, want %#v", i, row[i], w)
		}
	}
}

func TestLiveStream(t *testing.T) {
	c, _, ctx := liveClient(t, "pool_max_conns=1")
	sum, n := int64(0), 0
	err := c.Stream(ctx, "(1..1000)", nil, func(v any) error {
		x, ok := v.(int32)
		if !ok {
			return fmt.Errorf("%#v", v)
		}
		sum += int64(x)
		n++
		return nil
	})
	if err != nil || n != 1000 || sum != 500500 {
		t.Fatalf("%d items, sum %d: %v", n, sum, err)
	}
	stop := errors.New("stop")
	if err := c.Stream(ctx, "(1..1000)", nil, func(any) error { return stop }); err != stop {
		t.Fatalf("error %v", err)
	}
	// The connection read the rest, and is reused.
	if got, err := c.Submit(ctx, "1+1", nil); err != nil || fmt.Sprint(got) != "[2]" {
		t.Fatalf("%v %v", got, err)
	}
	if n := c.Stat().TotalConns(); n != 1 {
		t.Fatalf("%d connections", n)
	}
}

func TestLiveErrors(t *testing.T) {
	c, _, ctx := liveClient(t, "evaluation_timeout=500ms")
	_, err := c.Submit(ctx, "throw new IllegalStateException('caduceus boom')", nil)
	var e *Error
	if !errors.As(err, &e) || e.Code != 597 || !strings.Contains(e.Message, "caduceus boom") {
		t.Fatalf("error %v", err)
	}
	t.Log(e, e.Exceptions)
	if _, err := c.Submit(ctx, "g.V(", nil); !errors.As(err, &e) || e.Code != 597 {
		t.Fatalf("error %v", err)
	}
	if _, err := c.Submit(ctx, "Thread.sleep(5000); 1", nil); !errors.As(err, &e) || e.Code != 598 {
		t.Fatalf("error %v", err)
	}
	if got, err := c.Submit(ctx, "1", nil); err != nil || fmt.Sprint(got) != "[1]" {
		t.Fatalf("%v %v", got, err)
	}
}

func TestLiveCancel(t *testing.T) {
	c, _, ctx := liveClient(t, "")
	qctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	start := time.Now()
	if _, err := c.Submit(qctx, "Thread.sleep(4000); 1", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v", err)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatalf("took %v", time.Since(start))
	}
	if got, err := c.Submit(ctx, "2", nil); err != nil || fmt.Sprint(got) != "[2]" {
		t.Fatalf("%v %v", got, err)
	}
}

func TestLiveAuth(t *testing.T) {
	_, cfg, ctx := liveClient(t, "")
	if cfg.User == "" {
		t.Skip("GREMLIN_URL has no login")
	}
	bad := *cfg
	bad.Password = "caduceus-wrong-password"
	conn, err := Connect(ctx, &bad)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	_, err = conn.Submit(ctx, "1", nil)
	var e *Error
	if !errors.As(err, &e) || e.Code != 401 || strings.Contains(err.Error(), bad.Password) {
		t.Fatalf("error %v", err)
	}
}
