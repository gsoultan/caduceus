// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fake is a coordinator that serves pages from a script.
type fake struct {
	mu      sync.Mutex
	posts   []*http.Request
	bodies  []string
	deletes atomic.Int32
	busy    atomic.Int32 // 503s to send before the next page
	pages   []string     // pages after the POST's, by index
	first   string
	header  http.Header
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if f.busy.Load() > 0 {
		f.busy.Add(-1)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	for k, vs := range f.header {
		w.Header()[k] = vs
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/statement":
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.posts = append(f.posts, r)
		f.bodies = append(f.bodies, string(body))
		f.mu.Unlock()
		io.WriteString(w, f.first)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/page/"):
		var i int
		fmt.Sscanf(r.URL.Path, "/page/%d", &i)
		io.WriteString(w, f.pages[i])
	case r.Method == http.MethodDelete:
		f.deletes.Add(1)
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Path == "/v1/info":
		io.WriteString(w, `{"starting":false}`)
	default:
		http.NotFound(w, r)
	}
}

func fakeClient(t *testing.T, f *fake, mod func(*Config)) *Client {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	config := &Config{URL: srv.URL, User: "alice", Catalog: "tpch", Schema: "tiny", Session: map[string]string{"a": "x y"}}
	if mod != nil {
		mod(config)
	}
	c, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func next(i int) string { return fmt.Sprintf(`"nextUri":"/page/%d"`, i) }

func TestPaging(t *testing.T) {
	f := &fake{
		first: `{"id":"q1",` + next(0) + `,"stats":{"state":"QUEUED"}}`,
		pages: []string{
			`{"id":"q1",` + next(1) + `,"columns":[{"name":"n","type":"bigint"},{"name":"s","type":"varchar"}],"data":[[1,"a"],[2,"b"]]}`,
			`{"id":"q1",` + next(2) + `}`,
			`{"id":"q1","data":[[3,null]],"stats":{"state":"FINISHED"}}`,
		},
	}
	f.busy.Store(2)
	c := fakeClient(t, f, nil)
	rows, err := c.Query(t.Context(), "SELECT n, s FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if got := rows.Columns(); len(got) != 2 || got[1].Name != "s" {
		t.Fatalf("columns = %v", got)
	}
	var got []string
	for rows.Next() {
		var n int64
		var s *string
		if err := rows.Scan(&n, &s); err != nil {
			t.Fatal(err)
		}
		if s == nil {
			got = append(got, fmt.Sprintf("%d:NULL", n))
		} else {
			got = append(got, fmt.Sprintf("%d:%s", n, *s))
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "1:a,2:b,3:NULL" {
		t.Errorf("rows = %v", got)
	}
	if f.deletes.Load() != 0 {
		t.Error("a finished query was cancelled")
	}
	r := f.posts[0]
	if r.Header.Get("X-Trino-User") != "alice" || r.Header.Get("X-Trino-Catalog") != "tpch" ||
		r.Header.Get("X-Trino-Schema") != "tiny" || r.Header.Get("X-Trino-Session") != "a=x+y" ||
		r.Header.Get("X-Trino-Source") != "caduceus" {
		t.Errorf("headers = %v", r.Header)
	}
}

func TestArgumentsArePrepared(t *testing.T) {
	f := &fake{first: `{"id":"q","columns":[{"name":"x","type":"integer"}],"data":[[1]]}`}
	c := fakeClient(t, f, nil)
	if _, err := c.Exec(t.Context(), "SELECT ? WHERE ?", "o'brien", 5); err != nil {
		t.Fatal(err)
	}
	body := f.bodies[0]
	name, using, ok := strings.Cut(strings.TrimPrefix(body, "EXECUTE "), " USING ")
	if !ok || using != "'o''brien', 5" {
		t.Fatalf("body = %q", body)
	}
	if h := f.posts[0].Header.Get("X-Trino-Prepared-Statement"); h != name+"=SELECT+%3F+WHERE+%3F" {
		t.Errorf("prepared header = %q", h)
	}
	// The statement is not kept for later queries.
	if _, err := c.Exec(t.Context(), "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if h := f.posts[1].Header.Values("X-Trino-Prepared-Statement"); len(h) != 0 {
		t.Errorf("prepared header kept: %q", h)
	}
}

func TestSessionHeaders(t *testing.T) {
	f := &fake{first: `{"id":"q","updateType":"SET SESSION"}`, header: http.Header{
		"X-Trino-Set-Catalog":            {"memory"},
		"X-Trino-Set-Schema":             {"s"},
		"X-Trino-Set-Session":            {"b=1%2C2"},
		"X-Trino-Clear-Session":          {"a"},
		"X-Trino-Started-Transaction-Id": {"tx1"},
	}}
	c := fakeClient(t, f, nil)
	if _, err := c.Exec(t.Context(), "SET SESSION b = '1,2'"); err != nil {
		t.Fatal(err)
	}
	if c.Catalog() != "memory" || c.Schema() != "s" {
		t.Errorf("catalog %s schema %s", c.Catalog(), c.Schema())
	}
	if v, _ := c.SessionProperty("b"); v != "1,2" {
		t.Errorf("b = %q", v)
	}
	if _, ok := c.SessionProperty("a"); ok {
		t.Error("a was not cleared")
	}
	f.header = nil
	if _, err := c.Exec(t.Context(), "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if h := f.posts[1].Header.Get("X-Trino-Transaction-Id"); h != "tx1" {
		t.Errorf("transaction id = %q", h)
	}
}

func TestPresto(t *testing.T) {
	f := &fake{first: `{"id":"q"}`}
	c := fakeClient(t, f, func(c *Config) { c.Presto = true })
	if _, err := c.Exec(t.Context(), "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if f.posts[0].Header.Get("X-Presto-User") != "alice" || f.posts[0].Header.Get("X-Trino-User") != "" {
		t.Errorf("headers = %v", f.posts[0].Header)
	}
}

func TestQueryError(t *testing.T) {
	f := &fake{
		first: `{"id":"q",` + next(0) + `}`,
		pages: []string{`{"id":"q","error":{"message":"Table 'x' does not exist","errorCode":46,"errorName":"TABLE_NOT_FOUND","errorType":"USER_ERROR","errorLocation":{"lineNumber":1,"columnNumber":15}}}`},
	}
	c := fakeClient(t, f, nil)
	_, err := c.Query(t.Context(), "SELECT * FROM x")
	var e *Error
	if !errors.As(err, &e) || e.ErrorName != "TABLE_NOT_FOUND" || e.ErrorCode != 46 || e.Column != 15 || e.QueryID != "q" {
		t.Fatalf("err = %v", err)
	}
	if !strings.Contains(e.Error(), "line 1, column 15") {
		t.Errorf("message = %q", e.Error())
	}
}

func TestCloseCancels(t *testing.T) {
	f := &fake{
		first: `{"id":"q","columns":[{"name":"x","type":"integer"}],"data":[[1]],` + next(0) + `}`,
		pages: []string{`{"id":"q","data":[[2]]}`},
	}
	c := fakeClient(t, f, nil)
	rows, err := c.Query(t.Context(), "SELECT x")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal(rows.Err())
	}
	rows.Close()
	rows.Close()
	if n := f.deletes.Load(); n != 1 {
		t.Errorf("%d DELETEs", n)
	}
	if rows.Next() {
		t.Error("Next after Close")
	}
}

func TestContextCancelsQuery(t *testing.T) {
	release := make(chan struct{})
	var deletes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			io.WriteString(w, `{"id":"q","nextUri":"/slow"}`)
		case http.MethodDelete:
			deletes.Add(1)
		default:
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
	}))
	defer srv.Close()
	defer close(release)
	c, _ := NewClient(&Config{URL: srv.URL, User: "u"})
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, err := c.Query(ctx, "SELECT 1")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	if deletes.Load() != 1 {
		t.Errorf("%d DELETEs", deletes.Load())
	}
}

func TestBusyRetriesStopAtDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	c, _ := NewClient(&Config{URL: srv.URL, User: "u"})
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if _, err := c.Query(ctx, "SELECT 1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

func TestPollTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The server sees the client go only once the body is read.
		io.ReadAll(r.Body)
		<-r.Context().Done()
	}))
	defer srv.Close()
	c, _ := NewClient(&Config{URL: srv.URL, User: "u", PollTimeout: 100 * time.Millisecond})
	defer c.Close()
	_, err := c.Query(t.Context(), "SELECT 1")
	var ce *ConnError
	if !errors.As(err, &ce) {
		t.Fatalf("err = %v", err)
	}
}

func TestHostileResponses(t *testing.T) {
	for name, tc := range map[string]struct {
		body, want string
		status     int
	}{
		"not json":      {body: "<html>", want: "decoding"},
		"too large":     {body: `{"id":"` + strings.Repeat("x", 2048) + `"}`, want: "too large"},
		"forbidden":     {status: 403, body: strings.Repeat("no ", 1000), want: "HTTP 403"},
		"unauthorized":  {status: 401, want: "refused the credentials"},
		"short row":     {body: `{"columns":[{"name":"a","type":"integer"},{"name":"b","type":"integer"}],"data":[[1]]}`, want: "1 values for 2 columns"},
		"bad integer":   {body: `{"columns":[{"name":"a","type":"integer"}],"data":[["x"]]}`, want: "unexpected string"},
		"bad base64":    {body: `{"columns":[{"name":"a","type":"varbinary"}],"data":[["!!"]]}`, want: "illegal base64"},
		"bad zone":      {body: `{"columns":[{"name":"a","type":"timestamp(3) with time zone"}],"data":[["2020-01-01 00:00:00.000 Mars/Olympus"]]}`, want: "unknown zone"},
		"data no cols":  {body: `{"data":[[1]],"nextUri":"/x"}`, want: "rows without columns"},
		"row too short": {body: `{"columns":[{"name":"a","type":"row(x integer, y integer)"}],"data":[[[1]]]}`, want: "2 fields has 1"},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					return
				}
				if tc.status != 0 {
					w.WriteHeader(tc.status)
				}
				io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			c, _ := NewClient(&Config{URL: srv.URL, User: "u", MaxResponseSize: 1024})
			defer c.Close()
			rows, err := c.Query(t.Context(), "SELECT 1")
			if err == nil {
				for rows.Next() {
				}
				err = rows.Err()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if strings.Count(err.Error(), "no ") > 200 {
				t.Errorf("error not trimmed: %d bytes", len(err.Error()))
			}
		})
	}
}

func TestCredentialsStayHome(t *testing.T) {
	var leaked atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			leaked.Store(true)
		}
		io.WriteString(w, `{}`)
	}))
	defer other.Close()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"id":"q","nextUri":"`+other.URL+`/steal"}`)
	}))
	defer srv.Close()
	c, err := NewClient(&Config{URL: srv.URL, User: "u", Password: "secret", TLS: srv.Client().Transport.(*http.Transport).TLSClientConfig})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, err = c.Query(t.Context(), "SELECT 1")
	if err == nil || !strings.Contains(err.Error(), "another host") {
		t.Fatalf("err = %v", err)
	}
	if leaked.Load() {
		t.Error("the password went to another host")
	}
	if strings.Contains(err.Error(), "secret") {
		t.Error("the error has the password")
	}
}

func TestPasswordNeedsHTTPS(t *testing.T) {
	if _, err := NewClient(&Config{URL: "http://h:8080", User: "u", Password: "p"}); !errors.Is(err, ErrInvalidConnString) {
		t.Fatalf("err = %v", err)
	}
	if _, err := NewClient(&Config{URL: "http://h:8080"}); !errors.Is(err, ErrInvalidConnString) {
		t.Fatalf("no user: err = %v", err)
	}
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("trino://bob:p%40ss@db.example:8443/hive/sales?source=app&client_tags=a,b&session=query_max_run_time:1h,x:y&time_zone=UTC&poll_timeout=5s")
	if err != nil {
		t.Fatal(err)
	}
	want := &Config{URL: "https://db.example:8443", User: "bob", Password: "p@ss", Catalog: "hive", Schema: "sales",
		Source: "app", ClientTags: []string{"a", "b"}, Session: map[string]string{"query_max_run_time": "1h", "x": "y"},
		TimeZone: "UTC", PollTimeout: 5 * time.Second}
	if !reflect.DeepEqual(c, want) {
		t.Errorf("got %+v", c)
	}
	for in, url := range map[string]string{
		"trino://u@h":                 "https://h:443",
		"trino://u@h?ssl=false":       "http://h:8080",
		"http://u@h":                  "http://h:8080",
		"presto://u@[::1]:8081?ssl=0": "http://[::1]:8081",
	} {
		c, err := ParseConfig(in)
		if err != nil || c.URL != url {
			t.Errorf("%s: %v, %v", in, c, err)
		}
	}
	for _, bad := range []string{"h:8080", "mysql://h", "trino://u@", "trino://u@h:0", "trino://u@h/a/b/c", "trino://u@h?x=1", "trino://u@h?session=nocolon", "trino://u@h?poll_timeout=-1s", "trino://u:p%zz@h"} {
		_, err := ParseConfig(bad)
		if !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%s: err = %v", bad, err)
		}
	}
	if _, err := ParseConfig("trino://u:hunter2@h?x=1"); strings.Contains(err.Error(), "hunter2") {
		t.Error("the error quotes the password")
	}
}

func TestParseType(t *testing.T) {
	ty, err := ParseType(`row(id bigint, "a ""b""" array(map(varchar(10), decimal(10,2))), ts timestamp(6) with time zone, timestamp(3))`)
	if err != nil {
		t.Fatal(err)
	}
	if ty.Name != "row" || len(ty.Fields) != 4 {
		t.Fatalf("%+v", ty)
	}
	if f := ty.Fields[1]; f.Name != `a "b"` || f.Type.Elem.Value.Name != "decimal" || !reflect.DeepEqual(f.Type.Elem.Value.Params, []string{"10", "2"}) || f.Type.Elem.Key.Raw != "varchar(10)" {
		t.Errorf("field 1 = %+v", f)
	}
	if f := ty.Fields[2]; f.Name != "ts" || f.Type.Name != "timestamp with time zone" || f.Type.Params[0] != "6" {
		t.Errorf("field 2 = %+v %+v", f, f.Type)
	}
	if f := ty.Fields[3]; f.Name != "" || f.Type.Name != "timestamp" {
		t.Errorf("field 3 = %+v", f)
	}
	for _, s := range []string{"interval day to second", "double", "time(3) with time zone", "array(row(integer, varchar))"} {
		if ty, err := ParseType(s); err != nil || ty.Raw != s {
			t.Errorf("%s: %v %v", s, ty, err)
		}
	}
	for _, bad := range []string{"", "array(", "map(varchar)", "row(a integer", `row("x integer)`, "x)", strings.Repeat("array(", 40) + "integer" + strings.Repeat(")", 40)} {
		if _, err := ParseType(bad); !errors.Is(err, ErrBadType) {
			t.Errorf("%q: err = %v", bad, err)
		}
	}
}

func TestLiteral(t *testing.T) {
	type named string
	s := "p"
	for v, want := range map[any]string{
		"it's":             "'it''s'",
		named("x"):         "'x'",
		int8(-3):           "-3",
		uint64(1 << 63):    "9223372036854775808",
		1.5:                "DOUBLE '1.5'",
		math.Inf(-1):       "-infinity()",
		Decimal("-0.50"):   "DECIMAL '-0.50'",
		json.Number("12"):  "12",
		json.Number("1e3"): "DOUBLE '1e3'",
		Date{2026, 2, 3}:   "DATE '2026-02-03'",
		true:               "TRUE",
		&s:                 "'p'",
	} {
		if got, err := Literal(v); err != nil || got != want {
			t.Errorf("Literal(%#v) = %q, %v; want %q", v, got, err, want)
		}
	}
	for _, v := range []any{[]byte{0, 0xab}, []int{1, 2}, nil, []string(nil), time.Date(2026, 1, 2, 3, 4, 5, 6, time.FixedZone("", -3600))} {
		got, err := Literal(v)
		if err != nil {
			t.Errorf("%#v: %v", v, err)
		}
		t.Logf("%#v -> %s", v, got)
	}
	if got, _ := Literal(time.Date(2026, 1, 2, 3, 4, 5, 6, time.FixedZone("", -3600))); got != "TIMESTAMP '2026-01-02 03:04:05.000000006 -01:00'" {
		t.Errorf("time = %s", got)
	}
	if got, _ := Literal([]any{1, "a", nil}); got != "ARRAY[1,'a',NULL]" {
		t.Errorf("array = %s", got)
	}
	for _, bad := range []any{Decimal("1;DROP"), Decimal("-"), json.Number("x"), struct{}{}, map[string]int{}, Date{0, 1, 1}, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)} {
		if got, err := Literal(bad); err == nil {
			t.Errorf("Literal(%#v) = %q", bad, got)
		}
	}
}

func TestAssign(t *testing.T) {
	var (
		i8  int8
		u   uint
		f32 float32
		s   string
		n   *int64
		a   any
		b   []byte
		ns  named
	)
	src := []byte("abc")
	for _, tc := range []struct {
		dest, v any
		ok      bool
	}{
		{&i8, int64(127), true}, {&i8, int64(128), false}, {&i8, "12.000", true}, {&i8, "12.5", false},
		{&u, int64(-1), false}, {&f32, "1.25", true}, {&f32, 1e300, false}, {&s, int64(5), true},
		{&n, nil, true}, {&n, int64(3), true}, {&s, nil, false}, {&a, nil, true}, {&b, src, true},
		{&ns, "x", true}, {s, "x", false}, {(*string)(nil), "x", false}, {nil, 1, false}, {&s, []any{}, false},
	} {
		err := Assign(tc.dest, tc.v)
		if (err == nil) != tc.ok {
			t.Errorf("Assign(%T, %#v) = %v", tc.dest, tc.v, err)
		}
	}
	src[0] = 'x'
	if string(b) != "abc" || i8 != 12 || f32 != 1.25 || s != "5" || *n != 3 || ns != "x" {
		t.Errorf("i8 %d f32 %v s %q n %v b %q ns %q", i8, f32, s, *n, b, ns)
	}
	if !errors.Is(Assign(&s, nil), ErrNull) {
		t.Error("NULL into string")
	}
}

type named string

func FuzzParseType(f *testing.F) {
	for _, s := range []string{"row(a array(map(varchar, decimal(3,1))), \"b\" timestamp(3) with time zone)", "interval day to second", "array("} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		ty, err := ParseType(s)
		if err != nil {
			return
		}
		// A type that parses converts what JSON can carry without panicking.
		for _, v := range []any{nil, true, json.Number("1"), "x", []any{"1", nil}, map[string]any{"k": json.Number("2")}} {
			ty.convert(v)
		}
	})
}

func FuzzParseConfig(f *testing.F) {
	f.Add("trino://u:p@h:1/c/s?session=a:b&ssl=insecure")
	f.Add("presto://[::1]")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err != nil {
			if c != nil {
				t.Fatal("config with error")
			}
			return
		}
		if _, err := NewClient(c); err != nil && !errors.Is(err, ErrInvalidConnString) {
			t.Fatalf("NewClient = %v", err)
		}
	})
}
