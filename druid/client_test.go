// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package druid

import (
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const header = `["t","n","s","f","a","b"]
["LONG","LONG","STRING","DOUBLE","ARRAY<LONG>","LONG"]
["TIMESTAMP","BIGINT","VARCHAR","DOUBLE","ARRAY","BOOLEAN"]
`

func fake(t *testing.T, body string, status int) (*Client, *atomic.Int32, *[]map[string]any) {
	t.Helper()
	var deletes atomic.Int32
	var bodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			deletes.Add(1)
			w.WriteHeader(202)
			return
		}
		var b map[string]any
		json.NewDecoder(r.Body).Decode(&b)
		bodies = append(bodies, b)
		w.Header().Set("X-Druid-SQL-Query-Id", "q1")
		if status != 0 {
			w.WriteHeader(status)
		}
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	c, err := NewClient(Config{URL: srv.URL, Context: map[string]any{"sqlTimeZone": "UTC"}, MaxRowSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, &deletes, &bodies
}

func TestRows(t *testing.T) {
	c, deletes, bodies := fake(t, header+`["2026-01-02T03:04:05.006Z",7,"x",NaN,[1,2],1]`+"\n"+`[1700000000000,null,"y","Infinity",null,false]`+"\n\n", 0)
	_ = bodies
	rows, err := c.Query(t.Context(), "SELECT ?", "p", 2, 1.5, true, time.Unix(0, 0), []string{"a"})
	if err == nil {
		// NaN is not JSON: the row fails, as it should.
		for rows.Next() {
		}
		if rows.Err() == nil {
			t.Error("NaN was decoded")
		}
	}
	c, deletes, bodies = fake(t, header+`["2026-01-02T03:04:05.006Z",7,"x","NaN",[1,2],1]`+"\n"+`[1700000000000,null,"y","Infinity",null,false]`+"\n\n", 0)
	rows, err = c.Query(t.Context(), "SELECT ?", "p", 2, 1.5, true, time.Unix(0, 0).UTC(), []string{"a"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var got [][]any
	for rows.Next() {
		got = append(got, append([]any(nil), rows.Values()...))
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || !got[0][0].(time.Time).Equal(time.Date(2026, 1, 2, 3, 4, 5, 6e6, time.UTC)) || got[0][1] != int64(7) ||
		!math.IsNaN(got[0][3].(float64)) || !reflect.DeepEqual(got[0][4], []any{int64(1), int64(2)}) || got[0][5] != true ||
		got[1][0].(time.Time).UnixMilli() != 1700000000000 || got[1][1] != nil || !math.IsInf(got[1][3].(float64), 1) || got[1][5] != false {
		t.Errorf("rows = %#v", got)
	}
	if deletes.Load() != 0 {
		t.Error("a complete query was cancelled")
	}
	b := (*bodies)[0]
	ctx := b["context"].(map[string]any)
	if b["resultFormat"] != "arrayLines" || ctx["sqlTimeZone"] != "UTC" || !strings.HasPrefix(ctx["sqlQueryId"].(string), "caduceus-") {
		t.Errorf("body = %v", b)
	}
	params, _ := json.Marshal(b["parameters"])
	if string(params) != `[{"type":"VARCHAR","value":"p"},{"type":"BIGINT","value":2},{"type":"DOUBLE","value":1.5},{"type":"BOOLEAN","value":true},{"type":"TIMESTAMP","value":0},{"type":"ARRAY","value":["a"]},{"type":"VARCHAR","value":null}]` {
		t.Errorf("parameters = %s", params)
	}
	if rows.QueryID() != "q1" {
		t.Errorf("query id = %s", rows.QueryID())
	}
}

func TestTruncatedAndHostile(t *testing.T) {
	for name, tc := range map[string]struct {
		body, want string
		status     int
		cancels    bool
	}{
		"no blank line": {body: header + `[1,2,"x",1.0,[],1]` + "\n", want: "cut short", cancels: true},
		"cut mid row":   {body: header + `[1,2,"x"`, want: "decoding a row", cancels: true},
		"no header":     {body: "", want: "cut short", cancels: true},
		"short header":  {body: "[\"a\"]\n[\"LONG\"]\n[]\n", want: "1 names", cancels: true},
		"long row":      {body: header + `["` + strings.Repeat("x", 2000) + `"]` + "\n\n", want: "longer than", cancels: true},
		"wrong width":   {body: header + `[1]` + "\n\n", want: "1 values for 6", cancels: true},
		"wrong type":    {body: header + `[1,"x","x",1,[],1]` + "\n\n", want: "unexpected string", cancels: true},
		"new error":     {status: 400, body: `{"errorCode":"invalidInput","persona":"USER","category":"INVALID_INPUT","errorMessage":"Incorrect syntax"}`, want: "invalidInput: Incorrect syntax"},
		"old error":     {status: 500, body: `{"error":"Unknown exception","errorMessage":"boom","errorClass":"java.lang.X"}`, want: "Unknown exception: boom"},
		"html error":    {status: 502, body: strings.Repeat("<html>", 500), want: "HTTP 502"},
	} {
		t.Run(name, func(t *testing.T) {
			c, deletes, _ := fake(t, tc.body, tc.status)
			rows, err := c.Query(t.Context(), "SELECT 1")
			if err == nil {
				for rows.Next() {
				}
				err = rows.Err()
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if len(err.Error()) > 1100 {
				t.Errorf("error of %d bytes", len(err.Error()))
			}
			if tc.cancels && deletes.Load() != 1 {
				t.Errorf("%d cancels", deletes.Load())
			}
		})
	}
}

func TestCloseEarlyCancels(t *testing.T) {
	c, deletes, _ := fake(t, header+`[1,2,"x",1.0,[],1]`+"\n"+`[1,2,"x",1.0,[],1]`+"\n\n", 0)
	rows, err := c.Query(t.Context(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	rows.Next()
	rows.Close()
	rows.Close()
	if deletes.Load() != 1 {
		t.Errorf("%d cancels", deletes.Load())
	}
}

func TestCredentialsStayHome(t *testing.T) {
	var leaked atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			leaked.Store(true)
		}
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	c, _ := NewClient(Config{URL: srv.URL, User: "u", Password: "secret"})
	defer c.Close()
	c.Ping(t.Context())
	if leaked.Load() {
		t.Error("the password followed a redirect")
	}
}

func TestParameters(t *testing.T) {
	for _, bad := range []any{math.NaN(), math.Inf(1), uint64(math.MaxUint64), struct{}{}, map[string]int{}} {
		if _, err := toParameter(bad); err == nil {
			t.Errorf("%#v was sent", bad)
		}
	}
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("druid://admin:p%40ss@druid.example?sqlTimeZone=UTC&useCache=false&timeout=60000")
	if err != nil {
		t.Fatal(err)
	}
	if c.URL != "http://druid.example:8888" || c.User != "admin" || c.Password != "p@ss" ||
		!reflect.DeepEqual(c.Context, map[string]any{"sqlTimeZone": "UTC", "useCache": false, "timeout": int64(60000)}) {
		t.Errorf("got %+v", c)
	}
	if c, err := ParseConfig("druids://h:9088"); err != nil || c.URL != "https://h:9088" {
		t.Errorf("druids: %+v, %v", c, err)
	}
	for _, bad := range []string{"h:8888", "pg://h", "druid://", "druid://h:0", "druid://h?tls=x", "druid://%zz:p@h", "druid://#", "druid://[:"} {
		if _, err := ParseConfig(bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%s: %v", bad, err)
		}
	}
	if _, err := ParseConfig("druid://u:hunter2@h:0"); strings.Contains(err.Error(), "hunter2") {
		t.Error("the error quotes the password")
	}
}

func FuzzRows(f *testing.F) {
	f.Add(header + `["2026-01-02T03:04:05Z",7,"x","NaN",[1,2],1]` + "\n\n")
	f.Add("[\"a\"]\n[\"COMPLEX<json>\"]\n[\"OTHER\"]\n[{\"k\":[1]}]\n\n")
	f.Fuzz(func(t *testing.T, body string) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodDelete {
				io.WriteString(w, body)
			}
		}))
		defer srv.Close()
		c, _ := NewClient(Config{URL: srv.URL, MaxRowSize: 4096})
		defer c.Close()
		rows, err := c.Query(t.Context(), "SELECT 1")
		if err != nil {
			return
		}
		for rows.Next() {
			dest := make([]any, len(rows.Columns()))
			for i := range dest {
				dest[i] = new(any)
			}
			if err := rows.Scan(dest...); err != nil {
				t.Fatal(err)
			}
		}
		rows.Close()
	})
}

func FuzzParseConfig(f *testing.F) {
	f.Add("druid://u:p@h:1?tls=insecure&x=1")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err != nil {
			return
		}
		if _, err := NewClient(*c); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	})
}
