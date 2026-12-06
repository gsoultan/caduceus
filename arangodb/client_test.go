// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package arangodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newTestClient(t *testing.T, h http.HandlerFunc) *Client {
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := NewClient(Config{URL: srv.URL, User: "root", Password: "s3cret", Database: "my db"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestCursorBatches(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.EscapedPath())
		mu.Unlock()
		if u, p, ok := r.BasicAuth(); !ok || u != "root" || p != "s3cret" {
			w.WriteHeader(401)
			return
		}
		switch {
		case r.Method == "POST" && r.URL.Path == "/_db/my db/_api/cursor":
			var body map[string]any
			json.NewDecoder(r.Body).Decode(&body)
			if body["query"] != "FOR x IN @@c RETURN x" || body["batchSize"] != 2.0 {
				t.Errorf("body %v", body)
			}
			fmt.Fprint(w, `{"result":[1,2],"hasMore":true,"id":"77","count":5}`)
		case r.Method == "POST" && r.URL.Path == "/_db/my db/_api/cursor/77":
			mu.Lock()
			n := strings.Count(strings.Join(calls, " "), "cursor/77")
			mu.Unlock()
			if n == 1 {
				fmt.Fprint(w, `{"result":[3,4],"hasMore":true,"id":"77"}`)
			} else {
				fmt.Fprint(w, `{"result":[5],"hasMore":false,"extra":{"stats":{}}}`)
			}
		default:
			w.WriteHeader(404)
			fmt.Fprint(w, `{"error":true,"errorNum":1203,"errorMessage":"not found"}`)
		}
	})
	ctx := testContext(t)
	cur, err := c.QueryWith(ctx, "FOR x IN @@c RETURN x", map[string]any{"@c": "x"}, &QueryOptions{BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	var got []int
	for cur.Next() {
		var n int
		if err := cur.Scan(&n); err != nil {
			t.Fatal(err)
		}
		got = append(got, n)
	}
	if err := cur.Err(); err != nil || fmt.Sprint(got) != "[1 2 3 4 5]" {
		t.Fatalf("%v %v", got, err)
	}
	if n, _ := cur.Count(); n != 5 || cur.Stats() == nil {
		t.Fatal(n, cur.Stats())
	}
	// All results were sent, so Close has nothing to free.
	cur.Close()
	mu.Lock()
	defer mu.Unlock()
	if strings.Contains(strings.Join(calls, " "), "DELETE") {
		t.Fatalf("%v", calls)
	}
}

func TestCursorClose(t *testing.T) {
	deleted := make(chan string, 1)
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" {
			deleted <- r.URL.Path
			w.WriteHeader(202)
			return
		}
		fmt.Fprint(w, `{"result":[1],"hasMore":true,"id":"9"}`)
	})
	ctx, cancel := context.WithCancel(testContext(t))
	cur, err := c.Query(ctx, "x", nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	// Close frees the cursor even with the query's context done.
	if err := cur.Close(); err != nil {
		t.Fatal(err)
	}
	if p := <-deleted; p != "/_db/my db/_api/cursor/9" {
		t.Fatal(p)
	}
}

func TestErrors(t *testing.T) {
	for name, c := range map[string]struct {
		status int
		body   string
		check  func(error) bool
	}{
		"arango":       {404, `{"error":true,"code":404,"errorNum":1202,"errorMessage":"document not found"}`, IsNotFound},
		"conflict":     {409, `{"error":true,"errorNum":1210,"errorMessage":"unique constraint violated"}`, IsConflict},
		"precondition": {412, `{"error":true,"errorNum":1200,"errorMessage":"conflict"}`, IsPreconditionFailed},
		"plain":        {503, "service unavailable", func(err error) bool { var e *Error; return errors.As(err, &e) && e.Message == "service unavailable" }},
		"too large":    {200, `"` + strings.Repeat("x", 2000) + `"`, func(err error) bool { return errors.Is(err, ErrTooLarge) }},
		"not json":     {200, `{`, func(err error) bool { return err != nil && strings.Contains(err.Error(), "decode") }},
	} {
		t.Run(name, func(t *testing.T) {
			client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(c.status)
				io.WriteString(w, c.body)
			})
			client.max = 1000
			_, err := client.Version(testContext(t))
			if !c.check(err) {
				t.Fatalf("error %v", err)
			}
			if err != nil && strings.Contains(err.Error(), "s3cret") {
				t.Fatal("the password is in the error")
			}
		})
	}
}

func TestRedirectKeepsPassword(t *testing.T) {
	leaked := make(chan string, 1)
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked <- r.Header.Get("Authorization")
	}))
	defer other.Close()
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/steal", http.StatusTemporaryRedirect)
	})
	if _, err := c.Version(testContext(t)); err == nil {
		t.Fatal("no error")
	}
	select {
	case a := <-leaked:
		t.Fatalf("followed the redirect with %q", a)
	default:
	}
}

func TestNames(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) { t.Errorf("request %s", r.URL) })
	ctx := testContext(t)
	if _, err := c.ReadDocument(ctx, "a/../b", "k", new(any)); err == nil {
		t.Fatal("a slash in a collection name")
	}
	if _, err := c.CreateDocument(ctx, "", map[string]any{}, nil); err == nil {
		t.Fatal("an empty collection name")
	}
	if _, err := c.RemoveDocument(ctx, "c", "../x", nil); err == nil {
		t.Fatal("a slash in a key")
	}
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("arangodbs://root:p%40ss@db.example.com/shop?batch_size=50")
	if err != nil {
		t.Fatal(err)
	}
	if c.URL != "https://db.example.com:8529" || c.User != "root" || c.Password != "p@ss" || c.Database != "shop" || c.BatchSize != 50 {
		t.Fatalf("%+v", c)
	}
	c, err = ParseConfig("http://[::1]:9000")
	if err != nil || c.URL != "http://[::1]:9000" {
		t.Fatalf("%+v %v", c, err)
	}
	for _, bad := range []string{
		"arangodb://", "mongodb://h", "arangodb://h:0", "arangodb://[:]", "arangodb://h?x=1", "arangodb://u:%zz@h",
		"arangodb://h/a/b", "arangodb://#", "arangodb://h?tls=maybe", "arangodb://a b", "arangodb://h?batch_size=0",
	} {
		if _, err := ParseConfig(bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%q: %v", bad, err)
		}
	}
	if _, err := ParseConfig("arangodb://u:hunter2@h?x=%zz"); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Fatal(err)
	}
}

func FuzzParseConfig(f *testing.F) {
	f.Add("arangodb://u:p@h:8529/db?batch_size=5")
	f.Add("https://[::1]/x")
	f.Add("arangodb://#")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err != nil {
			return
		}
		if _, err := NewClient(*c); err != nil {
			t.Fatalf("%q: %v", s, err)
		}
		if u, err := url.Parse(c.URL); err != nil || u.User != nil {
			t.Fatalf("%q: %q", s, c.URL)
		}
	})
}
