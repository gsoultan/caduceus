// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package arangodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// The live tests run against the server ARANGO_URL names, such as
// arangodb://root:secret@127.0.0.1:8529. Each test works in a database of
// its own, dropped after.
func liveClient(t *testing.T) (*Client, context.Context) {
	t.Helper()
	u := os.Getenv("ARANGO_URL")
	if u == "" {
		t.Skip("ARANGO_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	root, err := Connect(ctx, u)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(root.Close)
	name := fmt.Sprintf("caduceus_%d", time.Now().UnixNano())
	if err := root.CreateDatabase(ctx, name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.DropDatabase(context.Background(), name) })
	return root.Use(name), ctx
}

type person struct {
	Key  string    `json:"_key,omitempty"`
	Name string    `json:"name"`
	Age  int       `json:"age"`
	Tags []string  `json:"tags"`
	When time.Time `json:"when"`
}

func TestLiveDocuments(t *testing.T) {
	c, ctx := liveClient(t)
	v, err := c.Version(ctx)
	if err != nil || v == "" {
		t.Fatal(v, err)
	}
	t.Log("server:", v)
	if err := c.CreateCollection(ctx, "people", nil); err != nil {
		t.Fatal(err)
	}
	when := time.Date(2024, 2, 29, 13, 14, 15, 0, time.UTC)
	var created person
	meta, err := c.CreateDocument(ctx, "people", person{Key: "alice", Name: "Alice \"A\" ü", Age: 30, Tags: []string{"x"}, When: when},
		&WriteOptions{ReturnNew: &created})
	if err != nil {
		t.Fatal(err)
	}
	if meta.Key != "alice" || meta.ID != "people/alice" || meta.Rev == "" || created.Name != "Alice \"A\" ü" {
		t.Fatalf("%+v %+v", meta, created)
	}
	var got person
	rev, err := c.ReadDocument(ctx, "people", "alice", &got)
	if err != nil || rev != meta.Rev || got.Age != 30 || !got.When.Equal(when) {
		t.Fatalf("%q %+v %v", rev, got, err)
	}
	if _, err := c.CreateDocument(ctx, "people", person{Key: "alice"}, nil); !IsConflict(err) {
		t.Fatalf("error %v", err)
	}
	if _, err := c.UpdateDocument(ctx, "people", "alice", map[string]any{"age": 31}, &WriteOptions{IfMatch: "nope"}); !IsPreconditionFailed(err) {
		t.Fatalf("error %v", err)
	}
	m2, err := c.UpdateDocument(ctx, "people", "alice", map[string]any{"age": 31}, &WriteOptions{IfMatch: rev})
	if err != nil || m2.Rev == rev {
		t.Fatalf("%+v %v", m2, err)
	}
	if _, err := c.ReplaceDocument(ctx, "people", "alice", person{Name: "A2"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := c.RemoveDocument(ctx, "people", "alice", nil); err != nil {
		t.Fatal(err)
	}
	_, err = c.ReadDocument(ctx, "people", "alice", &got)
	var e *Error
	if !IsNotFound(err) || !errors.As(err, &e) || e.Num != 1202 {
		t.Fatalf("error %v", err)
	}
	cols, err := c.Collections(ctx)
	if err != nil || len(cols) != 1 || cols[0].Name != "people" || cols[0].Edge() {
		t.Fatalf("%+v %v", cols, err)
	}
	if err := c.DropCollection(ctx, "people"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReadDocument(ctx, "a/b", "k", &got); err == nil {
		t.Fatal("a slash in a collection name should be refused")
	}
}

func TestLiveQuery(t *testing.T) {
	c, ctx := liveClient(t)
	if err := c.CreateCollection(ctx, "nums", nil); err != nil {
		t.Fatal(err)
	}
	if err := c.Exec(ctx, "FOR i IN 1..2500 INSERT {_key: TO_STRING(i), n: i, s: @s} INTO @@coll", map[string]any{"s": "it's", "@coll": "nums"}); err != nil {
		t.Fatal(err)
	}
	cur, err := c.QueryWith(ctx, "FOR d IN nums FILTER d.n >= @min SORT d.n RETURN d", map[string]any{"min": 1001},
		&QueryOptions{BatchSize: 100, Count: true})
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := cur.Count(); !ok || n != 1500 {
		t.Fatalf("count %d %v", n, ok)
	}
	sum, n := int64(0), 0
	for cur.Next() {
		var d struct {
			N int64  `json:"n"`
			S string `json:"s"`
		}
		if err := cur.Scan(&d); err != nil {
			t.Fatal(err)
		}
		if d.S != "it's" {
			t.Fatalf("%+v", d)
		}
		sum += d.N
		n++
	}
	if err := cur.Err(); err != nil || n != 1500 || sum != (1001+2500)*1500/2 {
		t.Fatalf("%d rows, sum %d: %v", n, sum, err)
	}
	if !strings.Contains(string(cur.Stats()), "stats") {
		t.Fatalf("stats %s", cur.Stats())
	}
	// Closing a cursor early frees it on the server.
	cur, err = c.QueryWith(ctx, "FOR d IN nums RETURN d.n", nil, &QueryOptions{BatchSize: 10, Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() || cur.id == "" {
		t.Fatal("a streaming cursor should have an id")
	}
	id := cur.id
	if err := cur.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = c.do(ctx, "POST", c.path("_api", "cursor", id), nil, nil, nil, nil)
	if !IsNotFound(err) {
		t.Fatalf("the cursor should be gone: %v", err)
	}
	vals, err := All[any](ctx, c, "RETURN [1, 2.5, 'x', null, true, {a: 1}]", nil)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(vals)
	if string(b) != `[[1,2.5,"x",null,true,{"a":1}]]` {
		t.Fatalf("%s", b)
	}
}

func TestLiveErrors(t *testing.T) {
	c, ctx := liveClient(t)
	_, err := c.Query(ctx, "FOR x IN", nil)
	var e *Error
	if !errors.As(err, &e) || e.Status != 400 || e.Num != 1501 {
		t.Fatalf("error %v", err)
	}
	t.Log(err)
	if _, err := c.Query(ctx, "FOR d IN nope RETURN d", nil); !IsNotFound(err) {
		t.Fatalf("error %v", err)
	}
	_, err = c.Query(ctx, "RETURN @x", nil)
	if !errors.As(err, &e) || e.Num != 1551 {
		t.Fatalf("error %v", err)
	}
	if _, err := c.QueryWith(ctx, "RETURN SLEEP(5)", nil, &QueryOptions{MaxRuntime: time.Second}); !errors.As(err, &e) {
		t.Fatalf("error %v", err)
	}
	qctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := c.Query(qctx, "RETURN SLEEP(5)", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v", err)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("took too long")
	}
	u, _ := ParseConfig(os.Getenv("ARANGO_URL"))
	u.Password = "caduceus-wrong-password"
	bad, err := NewClient(*u)
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	err = bad.Ping(ctx)
	if !errors.As(err, &e) || e.Status != 401 || strings.Contains(err.Error(), u.Password) {
		t.Fatalf("error %v", err)
	}
}

func TestLiveGraph(t *testing.T) {
	c, ctx := liveClient(t)
	if err := c.CreateGraph(ctx, "social", []EdgeDefinition{{Collection: "knows", From: []string{"users"}, To: []string{"users"}}}); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"a", "b", "c"} {
		if _, err := c.CreateDocument(ctx, "users", map[string]any{"_key": k}, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range [][2]string{{"a", "b"}, {"b", "c"}} {
		if _, err := c.CreateDocument(ctx, "knows", map[string]any{"_from": "users/" + e[0], "_to": "users/" + e[1]}, nil); err != nil {
			t.Fatal(err)
		}
	}
	keys, err := All[string](ctx, c, "FOR v IN 1..2 OUTBOUND 'users/a' GRAPH 'social' SORT v._key RETURN v._key", nil)
	if err != nil || strings.Join(keys, ",") != "b,c" {
		t.Fatalf("%v %v", keys, err)
	}
	cols, err := c.Collections(ctx)
	if err != nil {
		t.Fatal(err)
	}
	edges := 0
	for _, col := range cols {
		if col.Edge() {
			edges++
		}
	}
	if edges != 1 {
		t.Fatalf("%+v", cols)
	}
	if err := c.DropGraph(ctx, "social", true); err != nil {
		t.Fatal(err)
	}
}
