// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package nebula

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// The live tests run against the graphd NEBULA_URL names, such as
// nebula://root:nebula@127.0.0.1:9669. NEBULA_STORAGE, such as
// storaged0:9779, is the storage host to register if the cluster has none
// yet. The tests work in a space of their own, which setup creates.
const liveSpace = "caduceus_live"

var setupOnce sync.Once
var setupErr error

func liveClient(t *testing.T, space string) (*Client, context.Context) {
	t.Helper()
	u := os.Getenv("NEBULA_URL")
	if u == "" {
		t.Skip("NEBULA_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	setupOnce.Do(func() { setupErr = setup(ctx, u) })
	if setupErr != nil {
		t.Fatal(setupErr)
	}
	cfg, err := ParseConfig(u)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Space = space
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, ctx
}

// retry runs a statement until it works, for schema changes, which reach
// the graph and storage services a heartbeat later.
func retry(ctx context.Context, c *Client, stmt string) (*ResultSet, error) {
	for {
		rs, err := c.Execute(ctx, stmt, nil)
		if err == nil || ctx.Err() != nil {
			return rs, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(time.Second):
		}
	}
}

func setup(ctx context.Context, u string) error {
	c, err := Open(ctx, u)
	if err != nil {
		return err
	}
	defer c.Close()
	if s := os.Getenv("NEBULA_STORAGE"); s != "" {
		host, port, _ := strings.Cut(s, ":")
		if _, err := c.Execute(ctx, fmt.Sprintf("ADD HOSTS %q:%s", host, port), nil); err != nil && !strings.Contains(err.Error(), "Existed") {
			return err
		}
	}
	for {
		rs, err := c.Execute(ctx, "SHOW HOSTS", nil)
		if err != nil {
			return err
		}
		if len(rs.Rows) > 0 && rs.Rows[0][2] == "ONLINE" {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no storage host is online: %v", rs.Rows)
		case <-time.After(time.Second):
		}
	}
	if _, err := c.Execute(ctx, "CREATE SPACE IF NOT EXISTS "+liveSpace+"(partition_num=1, replica_factor=1, vid_type=FIXED_STRING(32))", nil); err != nil {
		return err
	}
	for _, stmt := range []string{
		"USE " + liveSpace + "; CREATE TAG IF NOT EXISTS person(name string, age int)",
		"USE " + liveSpace + "; CREATE EDGE IF NOT EXISTS knows(since datetime)",
	} {
		if _, err := retry(ctx, c, stmt); err != nil {
			return err
		}
	}
	// Writes work once storage has the schema too.
	_, err = retry(ctx, c, "USE "+liveSpace+"; INSERT VERTEX person(name, age) VALUES 'probe':('probe', 0)")
	return err
}

func TestLiveTypes(t *testing.T) {
	c, ctx := liveClient(t, "")
	rs, err := c.Execute(ctx, `YIELD 1 AS a, 2.5 AS b, "it's \"q\"" AS c, true AS d, NULL AS e, [1, 'x'] AS f,
		{k: 1} AS g, date('2024-02-29') AS h, time('13:14:15.123') AS i,
		datetime('2024-02-29T13:14:15.123456') AS j, duration({days: 1, hours: 2}) AS k,
		ST_Point(1.5, 2.5) AS l, sqrt(-1) AS m, $p AS n, $q AS o`,
		map[string]any{"p": []any{"a", 1, nil}, "q": map[string]any{"when": time.Date(2020, 1, 2, 3, 4, 5, 6000, time.UTC)}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(rs.Columns, "") != "abcdefghijklmno" || len(rs.Rows) != 1 {
		t.Fatalf("%v %v", rs.Columns, rs.Rows)
	}
	r := rs.Rows[0]
	want := []any{int64(1), 2.5, `it's "q"`, true, nil}
	for i, w := range want {
		if r[i] != w {
			t.Errorf("%d: %#v", i, r[i])
		}
	}
	checks := []bool{
		fmt.Sprint(r[5]) == "[1 x]",
		fmt.Sprint(r[6]) == "map[k:1]",
		r[7] == Date{2024, 2, 29},
		r[8] == Time{13, 14, 15, 123000},
		r[9] == time.Date(2024, 2, 29, 13, 14, 15, 123456000, time.UTC),
		r[10] == Duration{Seconds: 93600},
		r[11].(Geography).Point != nil && *r[11].(Geography).Point == Coordinate{1.5, 2.5},
		math.IsNaN(r[12].(float64)),
		fmt.Sprint(r[13]) == "[a 1 <nil>]",
		r[14].(map[string]any)["when"] == time.Date(2020, 1, 2, 3, 4, 5, 6000, time.UTC),
	}
	for i, ok := range checks {
		if !ok {
			t.Errorf("%d: %#v", i+5, r[i+5])
		}
	}
}

func TestLiveGraph(t *testing.T) {
	c, ctx := liveClient(t, liveSpace)
	if _, err := c.Execute(ctx, `INSERT VERTEX person(name, age) VALUES "a":($n, 30), "b":("Bob", 40);
		INSERT EDGE knows(since) VALUES "a"->"b"@7:(datetime("2020-01-02T03:04:05"))`, map[string]any{"n": "Al'ice"}); err != nil {
		t.Fatal(err)
	}
	rs, err := c.Execute(ctx, `FETCH PROP ON person "a" YIELD vertex AS v`, nil)
	if err != nil {
		t.Fatal(err)
	}
	v, ok := rs.Rows[0][0].(Vertex)
	if !ok || v.ID != "a" || len(v.Tags) != 1 || v.Tags[0].Name != "person" || v.Tags[0].Props["name"] != "Al'ice" || v.Tags[0].Props["age"] != int64(30) {
		t.Fatalf("%#v", rs.Rows)
	}
	rs, err = c.Execute(ctx, `GO FROM "a" OVER knows YIELD edge AS e`, nil)
	if err != nil {
		t.Fatal(err)
	}
	e, ok := rs.Rows[0][0].(Edge)
	if !ok || e.Src != "a" || e.Dst != "b" || e.Name != "knows" || e.Ranking != 7 || e.Type <= 0 ||
		e.Props["since"] != time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC) {
		t.Fatalf("%#v", rs.Rows)
	}
	rs, err = c.Execute(ctx, `MATCH p = (x:person)-[:knows]->(y) WHERE id(x) == "a" RETURN p`, nil)
	if err != nil {
		t.Fatal(err)
	}
	p, ok := rs.Rows[0][0].(Path)
	if !ok || p.Src.ID != "a" || len(p.Steps) != 1 || p.Steps[0].Dst.ID != "b" || p.Steps[0].Ranking != 7 {
		t.Fatalf("%#v", rs.Rows)
	}
	if rs.Space != liveSpace || rs.Latency <= 0 {
		t.Fatalf("%q %v", rs.Space, rs.Latency)
	}
}

func TestLiveErrors(t *testing.T) {
	c, ctx := liveClient(t, "")
	_, err := c.Execute(ctx, "YIELD foo(", nil)
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeSyntaxError {
		t.Fatalf("error %v", err)
	}
	if _, err := c.Execute(ctx, "FETCH PROP ON person 'x' YIELD vertex AS v", nil); !errors.As(err, &e) {
		t.Fatalf("error %v", err)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	cfg, _ := ParseConfig(os.Getenv("NEBULA_URL"))
	cfg.Password = "caduceus-wrong-password"
	conn, err := Connect(ctx, cfg)
	if err == nil {
		conn.Close(ctx)
	}
	if err != nil && strings.Contains(err.Error(), cfg.Password) {
		t.Fatal("the password is in the error")
	} else if err == nil {
		t.Log("the server does not check passwords")
	} else if !errors.As(err, &e) || e.Code != CodeBadUsernamePassword {
		t.Fatalf("error %v", err)
	}
}

func TestLiveSessionLost(t *testing.T) {
	c, ctx := liveClient(t, "")
	var id int64
	if err := c.WithConn(ctx, func(conn *Conn) error { id = conn.session; return nil }); err != nil {
		t.Fatal(err)
	}
	cfg, _ := ParseConfig(os.Getenv("NEBULA_URL"))
	killer, err := Connect(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer killer.Close(ctx)
	if _, err := killer.Execute(ctx, fmt.Sprintf("KILL SESSION %d", id), nil); err != nil {
		t.Fatal(err)
	}
	// The pooled session is gone; the client replaces it and runs the
	// statement on the new one.
	rs, err := c.Execute(ctx, "YIELD 42 AS x", nil)
	if err != nil || rs.Rows[0][0] != int64(42) {
		t.Fatalf("%v %v", rs, err)
	}
}

func TestLiveSpaceIsolation(t *testing.T) {
	c, ctx := liveClient(t, "")
	// A statement that moves its session to another space leaves the
	// session out of the pool.
	if _, err := c.Execute(ctx, "USE "+liveSpace, nil); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		rs, err := c.Execute(ctx, "YIELD 1", nil)
		if err != nil || rs.Space != "" {
			t.Fatalf("space %q: %v", rs.Space, err)
		}
	}
}
