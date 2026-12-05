// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"context"
	"errors"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The live tests run against the server NEO4J_URL names, such as
// neo4j://neo4j:password@127.0.0.1:7687, and are skipped without it.
func liveURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("NEO4J_URL")
	if u == "" {
		t.Skip("NEO4J_URL not set")
	}
	return u
}

func liveConn(t *testing.T) *Conn {
	t.Helper()
	c, err := Connect(t.Context(), liveURL(t))
	if err != nil {
		t.Fatalf("Connect = %v", err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func isMemgraph(c *Conn) bool { return strings.Contains(c.ServerAgent(), "Memgraph") }

// label is a label of the test's own, so tests clean up only their nodes.
func label(t *testing.T, c *Conn) string {
	t.Helper()
	l := "Caduceus" + strings.NewReplacer("/", "_", "-", "_").Replace(t.Name()) + time.Now().Format("150405999999")
	t.Cleanup(func() {
		ctx := context.Background()
		if c.IsClosed() {
			var err error
			if c, err = Connect(ctx, os.Getenv("NEO4J_URL")); err != nil {
				return
			}
			defer c.Close(ctx)
		}
		if r, err := c.Run(ctx, "MATCH (n:"+l+") DETACH DELETE n", nil); err == nil {
			_ = r.Close(ctx)
		}
	})
	return l
}

func single(t *testing.T, c *Conn, query string, params map[string]any) *Record {
	t.Helper()
	r, err := c.Run(t.Context(), query, params)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	rec, err := r.Single(t.Context())
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return rec
}

func TestLiveConnect(t *testing.T) {
	c := liveConn(t)
	major, minor := c.ProtocolVersion()
	t.Logf("%s over Bolt %d.%d", c.ServerAgent(), major, minor)
	if c.ServerAgent() == "" || major < 4 {
		t.Errorf("agent %q, Bolt %d.%d", c.ServerAgent(), major, minor)
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := c.CheckConn(); err != nil {
		t.Fatal(err)
	}
}

func TestLiveWrongPassword(t *testing.T) {
	config, err := ParseConfig(liveURL(t))
	if err != nil {
		t.Fatal(err)
	}
	if config.User == "" {
		t.Skip("the server has no authentication")
	}
	config.Password += "x"
	_, err = ConnectConfig(t.Context(), config)
	var e *Error
	if !errors.As(err, &e) || !e.authentication() || IsRetryable(err) {
		t.Fatalf("wrong password = %v", err)
	}
	if strings.Contains(err.Error(), config.Password) {
		t.Error("the error quotes the password")
	}
}

func TestLiveValues(t *testing.T) {
	c := liveConn(t)
	values := map[string]any{
		"null": nil, "true": true, "false": false,
		"tiny": int64(-16), "i8": int64(-100), "i16": int64(30000), "i32": int64(-2000000000), "i64": int64(math.MinInt64),
		"float": 1.5, "string": "héllo ✓", "long": strings.Repeat("x", 70000),
		"list": []any{int64(1), "two", 3.0, nil, []any{true}},
		"map":  map[string]any{"a": int64(1), "b": map[string]any{"c": "d"}},
		"bigList": func() []any {
			l := make([]any, 300)
			for i := range l {
				l[i] = int64(i)
			}
			return l
		}(),
		"date":          NewDate(2024, time.February, 29),
		"localtime":     NewLocalTime(13, 45, 30, 500_000_000),
		"localdatetime": NewLocalDateTime(time.Date(1999, 12, 31, 23, 59, 59, 123456789, time.UTC)),
		"duration":      Duration{Months: 14, Days: 3, Seconds: 3700, Nanos: 5},
	}
	if !isMemgraph(c) {
		// Memgraph has no byte arrays, and hangs up on one.
		values["bytes"] = []byte{0, 1, 2, 255}
		berlin, err := time.LoadLocation("Europe/Berlin")
		if err != nil {
			t.Fatal(err)
		}
		values["offsettime"] = OffsetTime{Time: NewLocalTime(8, 0, 0, 0), Offset: 2 * time.Hour}
		values["datetime"] = time.Date(2024, 3, 31, 2, 30, 0, 1, time.FixedZone("", -5*3600))
		values["zoned"] = time.Date(2024, 7, 1, 12, 0, 0, 0, berlin)
		values["utc"] = time.Date(2024, 7, 1, 12, 0, 0, 0, time.UTC)
		values["point2d"] = Point2D{SRID: 4326, X: 13.4, Y: 52.5}
		values["point3d"] = Point3D{SRID: 9157, X: 1, Y: 2, Z: 3}
	}
	if isMemgraph(c) {
		// Memgraph keeps microseconds, and a duration as days and seconds.
		values["localdatetime"] = NewLocalDateTime(time.Date(1999, 12, 31, 23, 59, 59, 123456000, time.UTC))
		values["duration"] = Duration{Days: 3, Seconds: 3700}
	}
	for name, want := range values {
		rec := single(t, c, "RETURN $v AS v", map[string]any{"v": want})
		got := rec.Values[0]
		if wt, ok := want.(time.Time); ok {
			gt, ok := got.(time.Time)
			if !ok || !gt.Equal(wt) {
				t.Errorf("%s = %v (%T), want %v", name, got, got, want)
				continue
			}
			if wn, gn := wt.Location().String(), gt.Location().String(); strings.Contains(wn, "/") && wn != gn {
				t.Errorf("%s zone = %s, want %s", name, gn, wn)
			}
			_, wo := wt.Zone()
			if _, gotOff := gt.Zone(); gotOff != wo {
				t.Errorf("%s offset = %d, want %d", name, gotOff, wo)
			}
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %#v, want %#v", name, got, want)
		}
	}
	// Go types sent as their nearest Cypher type.
	rec := single(t, c, "RETURN $a AS a, $b AS b, $c AS c, $d AS d", map[string]any{
		"a": []string{"x", "y"}, "b": []float32{0.5, 0.25}, "c": uint16(7), "d": map[string]int{"k": 1},
	})
	want := []any{[]any{"x", "y"}, []any{0.5, 0.25}, int64(7), map[string]any{"k": int64(1)}}
	if !reflect.DeepEqual(rec.Values, want) {
		t.Errorf("Go types = %#v", rec.Values)
	}
	if _, err := c.Run(t.Context(), "RETURN $v", map[string]any{"v": struct{}{}}); !errors.Is(err, ErrUnsupportedValue) {
		t.Errorf("a struct = %v", err)
	}
	if _, err := c.Run(t.Context(), "RETURN $v", map[string]any{"v": uint64(math.MaxUint64)}); !errors.Is(err, ErrUnsupportedValue) {
		t.Errorf("a uint64 past int64 = %v", err)
	}
	// The connection is fine after a parameter it refused.
	if rec := single(t, c, "RETURN 1 AS one", nil); rec.Values[0] != int64(1) {
		t.Errorf("after a refused parameter: %v", rec.Values)
	}
}

func TestLiveGraph(t *testing.T) {
	c := liveConn(t)
	l := label(t, c)
	r, err := c.Run(t.Context(), "CREATE (a:"+l+" {name: 'a'})-[:KNOWS {since: 2020}]->(b:"+l+" {name: 'b'})<-[:LIKES]-(c:"+l+" {name: 'c'})", nil)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := r.Consume(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if summary.Counters["nodes-created"] != 3 || summary.Counters["relationships-created"] != 2 {
		t.Errorf("counters = %v", summary.Counters)
	}
	if summary.QueryType != "w" && summary.QueryType != "rw" {
		t.Errorf("query type = %q", summary.QueryType)
	}
	rec := single(t, c, "MATCH p = (a:"+l+" {name: 'a'})-[:KNOWS]->(b)<-[:LIKES]-(x) RETURN p, a, b", nil)
	var path Path
	var a, b Node
	if err := rec.Scan(&path, &a, &b); err != nil {
		t.Fatal(err)
	}
	if len(path.Nodes) != 3 || len(path.Relationships) != 2 {
		t.Fatalf("path = %+v", path)
	}
	if path.Nodes[0].Props["name"] != "a" || path.Nodes[2].Props["name"] != "c" || a.Labels[0] != l {
		t.Errorf("path nodes = %+v", path.Nodes)
	}
	knows, likes := path.Relationships[0], path.Relationships[1]
	if knows.Type != "KNOWS" || knows.StartID != a.ID || knows.EndID != b.ID || knows.Props["since"] != int64(2020) {
		t.Errorf("KNOWS = %+v", knows)
	}
	// LIKES runs against the walk: from c to b.
	if likes.Type != "LIKES" || likes.StartID != path.Nodes[2].ID || likes.EndID != b.ID {
		t.Errorf("LIKES = %+v", likes)
	}
	if major, _ := c.ProtocolVersion(); major >= 5 {
		if a.ElementID == "" || knows.StartElementID != a.ElementID || likes.EndElementID != b.ElementID {
			t.Errorf("element ids: a %q, KNOWS %+v, LIKES %+v", a.ElementID, knows, likes)
		}
	}
	rec = single(t, c, "MATCH (a:"+l+" {name:'a'})-[r]->(b) RETURN r", nil)
	rel, err := Get[Relationship](rec, "r")
	if err != nil || rel.StartID != a.ID || rel.EndID != b.ID {
		t.Errorf("relationship = %+v, %v", rel, err)
	}
}

func TestLiveStreaming(t *testing.T) {
	config, err := ParseConfig(liveURL(t))
	if err != nil {
		t.Fatal(err)
	}
	config.FetchSize = 3
	c, err := ConnectConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(t.Context())
	ctx := t.Context()

	r, err := c.Run(ctx, "UNWIND range(1, 10) AS i RETURN i", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r.Keys(), []string{"i"}) {
		t.Errorf("keys = %v", r.Keys())
	}
	var sum int
	for r.Next(ctx) {
		var i int
		if err := r.Scan(&i); err != nil {
			t.Fatal(err)
		}
		sum += i
	}
	if err := r.Err(); err != nil || sum != 55 {
		t.Fatalf("sum = %d, %v", sum, err)
	}
	if _, err := c.Run(ctx, "RETURN 1", nil); err != nil {
		t.Fatalf("after reading to the end: %v", err)
	} else if _, err := c.Run(ctx, "RETURN 1", nil); !errors.Is(err, ErrBusy) {
		t.Fatalf("a second query with a result open = %v", err)
	}
	c.result.Close(ctx)

	// Closed early, mid-batch and between batches: the rest is dropped and
	// the connection usable.
	for _, read := range []int{0, 1, 3, 4} {
		r, err := c.Run(ctx, "UNWIND range(1, 100000) AS i RETURN i", nil)
		if err != nil {
			t.Fatal(err)
		}
		for range read {
			r.Next(ctx)
		}
		if err := r.Close(ctx); err != nil {
			t.Fatalf("Close after %d = %v", read, err)
		}
		if rec := single(t, c, "RETURN 2 AS two", nil); rec.Values[0] != int64(2) {
			t.Fatalf("after closing early: %v", rec.Values)
		}
	}

	recs, err := mustRun(t, c, "UNWIND range(1, 7) AS i RETURN i, i * 2 AS twice").Collect(ctx)
	if err != nil || len(recs) != 7 {
		t.Fatalf("Collect = %d, %v", len(recs), err)
	}
	if v, _ := recs[6].Get("twice"); v != int64(14) {
		t.Errorf("twice = %v", v)
	}
	if _, err := mustRun(t, c, "UNWIND [1, 2] AS i RETURN i").Single(ctx); !errors.Is(err, ErrTooManyRows) {
		t.Errorf("Single of two = %v", err)
	}
	if _, err := mustRun(t, c, "UNWIND [] AS i RETURN i").Single(ctx); !errors.Is(err, ErrNoRows) {
		t.Errorf("Single of none = %v", err)
	}
}

func mustRun(t *testing.T, c *Conn, query string) *Result {
	t.Helper()
	r, err := c.Run(t.Context(), query, nil)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return r
}

func TestLiveFailures(t *testing.T) {
	c := liveConn(t)
	ctx := t.Context()
	_, err := c.Run(ctx, "RETURN nonsense(", nil)
	var e *Error
	if !errors.As(err, &e) || e.Classification() != "ClientError" || e.Retryable() {
		t.Fatalf("syntax error = %#v", err)
	}
	if rec := single(t, c, "RETURN 3 AS three", nil); rec.Values[0] != int64(3) {
		t.Fatalf("after a syntax error: %v", rec.Values)
	}
	// An error while streaming, after some records.
	r, err := c.Run(ctx, "UNWIND [1, 2, 0] AS i RETURN 10 / i", nil)
	if err != nil {
		t.Fatal(err)
	}
	for r.Next(ctx) {
	}
	if !errors.As(r.Err(), &e) {
		t.Fatalf("division by zero = %v", r.Err())
	}
	if rec := single(t, c, "RETURN 4 AS four", nil); rec.Values[0] != int64(4) {
		t.Fatalf("after a failure mid-stream: %v", rec.Values)
	}
}

func TestLiveTransactions(t *testing.T) {
	c := liveConn(t)
	ctx := t.Context()
	l := label(t, c)
	count := func() int64 {
		return single(t, c, "MATCH (n:"+l+") RETURN count(n) AS n", nil).Values[0].(int64)
	}

	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Run(ctx, "RETURN 1", nil); !errors.Is(err, ErrBusy) {
		t.Errorf("Run beside a transaction = %v", err)
	}
	first, err := tx.Run(ctx, "UNWIND range(1, 5) AS i CREATE (:"+l+" {i: i}) RETURN i", nil)
	if err != nil {
		t.Fatal(err)
	}
	// A second query with the first's records unread: they are buffered.
	second, err := tx.Run(ctx, "MATCH (n:"+l+") RETURN count(n) AS n", nil)
	if err != nil {
		t.Fatal(err)
	}
	if rec, err := second.Single(ctx); err != nil || rec.Values[0] != int64(5) {
		t.Fatalf("count in the transaction = %v, %v", rec, err)
	}
	if recs, err := first.Collect(ctx); err != nil || len(recs) != 5 {
		t.Fatalf("the first result, buffered = %d, %v", len(recs), err)
	}
	bookmark, err := tx.Commit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !isMemgraph(c) && (bookmark == "" || c.LastBookmark() != bookmark) {
		t.Errorf("bookmark %q, last %q", bookmark, c.LastBookmark())
	}
	if err := tx.Rollback(ctx); !errors.Is(err, ErrClosed) {
		t.Errorf("Rollback after Commit = %v", err)
	}
	if n := count(); n != 5 {
		t.Fatalf("committed %d", n)
	}

	tx, _ = c.Begin(ctx)
	if r, err := tx.Run(ctx, "CREATE (:"+l+")", nil); err != nil {
		t.Fatal(err)
	} else if _, err := r.Consume(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n := count(); n != 5 {
		t.Fatalf("after rollback %d", n)
	}

	// A begin that never sent anything.
	tx, _ = c.Begin(ctx)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// A failure in a transaction ends it; the connection goes on.
	tx, _ = c.Begin(ctx)
	if _, err := tx.Run(ctx, "CREATE (:"+l+")", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Run(ctx, "RETURN nonsense(", nil); err == nil {
		t.Fatal("a syntax error in a transaction succeeded")
	}
	if _, err := tx.Run(ctx, "RETURN 1", nil); !errors.Is(err, ErrClosed) {
		t.Errorf("Run after a failure = %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Errorf("Rollback after a failure = %v", err)
	}
	if n := count(); n != 5 {
		t.Fatalf("after a failed transaction %d", n)
	}

	err = BeginFunc(ctx, c, TxConfig{Metadata: map[string]any{"app": "caduceus"}, Timeout: 10 * time.Second}, func(tx *Tx) error {
		r, err := tx.Run(ctx, "CREATE (:"+l+")", nil)
		if err != nil {
			return err
		}
		_, err = r.Consume(ctx)
		return err
	})
	if err != nil || count() != 6 {
		t.Fatalf("BeginFunc = %v, %d", err, count())
	}
	mine := errors.New("mine")
	if err := BeginFunc(ctx, c, TxConfig{}, func(tx *Tx) error { return mine }); !errors.Is(err, mine) {
		t.Errorf("BeginFunc's own error = %v", err)
	}
}

func TestLiveCancel(t *testing.T) {
	c := liveConn(t)
	if isMemgraph(c) {
		t.Skip("Memgraph builds the range in memory rather than streaming it")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	r, err := c.Run(ctx, "UNWIND range(1, 2000000000) AS i WITH i WHERE i < 0 RETURN count(i)", nil)
	if err == nil {
		_, err = r.Consume(ctx)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a query past its deadline = %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Errorf("took %v to give up", time.Since(start))
	}
	if !c.IsClosed() {
		t.Error("the interrupted connection is still open")
	}
	if _, err := c.Run(t.Context(), "RETURN 1", nil); err == nil {
		t.Error("a broken connection ran a query")
	}
	done, cancelled := context.WithCancel(t.Context())
	cancelled()
	if _, err := Connect(done, liveURL(t)); !errors.Is(err, context.Canceled) {
		t.Errorf("Connect with a cancelled context = %v", err)
	}
}

func TestLivePool(t *testing.T) {
	ctx := t.Context()
	pool, err := NewPool(ctx, liveURL(t)+sep(liveURL(t))+"pool_max_conns=3")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	c := liveConn(t)
	l := label(t, c)

	errs := make(chan error, 20)
	for i := range 20 {
		go func() {
			errs <- pool.ExecuteWrite(ctx, func(tx *Tx) error {
				r, err := tx.Run(ctx, "CREATE (:"+l+" {i: $i})", map[string]any{"i": i})
				if err != nil {
					return err
				}
				_, err = r.Consume(ctx)
				return err
			})
		}()
	}
	for range 20 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	var n int64
	err = pool.ExecuteRead(ctx, func(tx *Tx) error {
		r, err := tx.Run(ctx, "MATCH (n:"+l+") RETURN count(n)", nil)
		if err != nil {
			return err
		}
		rec, err := r.Single(ctx)
		if err != nil {
			return err
		}
		return rec.Scan(&n)
	})
	if err != nil || n != 20 {
		t.Fatalf("count = %d, %v", n, err)
	}
	if s := pool.Stat(); s.TotalConns() > 3 || s.AcquiredConns() != 0 {
		t.Errorf("total %d, acquired %d", s.TotalConns(), s.AcquiredConns())
	}

	r, err := pool.Run(ctx, "UNWIND range(1, 3) AS i RETURN i", nil)
	if err != nil {
		t.Fatal(err)
	}
	if recs, err := r.Collect(ctx); err != nil || len(recs) != 3 {
		t.Fatalf("pool Run = %d, %v", len(recs), err)
	}
	if s := pool.Stat(); s.AcquiredConns() != 0 {
		t.Errorf("a read result kept its connection: %d", s.AcquiredConns())
	}

	mine := errors.New("mine")
	calls := 0
	if err := pool.ExecuteWrite(ctx, func(tx *Tx) error { calls++; return mine }); !errors.Is(err, mine) || calls != 1 {
		t.Errorf("ExecuteWrite with its own error = %v after %d calls", err, calls)
	}
	func() {
		defer func() { _ = recover() }()
		_ = pool.ExecuteWrite(ctx, func(tx *Tx) error { panic("boom") })
	}()
	if s := pool.Stat(); s.AcquiredConns() != 0 {
		t.Errorf("a panic kept its connection: %d", s.AcquiredConns())
	}
	pool.Close()
	if _, err := pool.Run(ctx, "RETURN 1", nil); !errors.Is(err, ErrClosed) {
		t.Errorf("Run on a closed pool = %v", err)
	}
}

func sep(u string) string {
	if strings.Contains(u, "?") {
		return "&"
	}
	return "?"
}
