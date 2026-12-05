// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package weaviate

import (
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseConfig(t *testing.T) {
	for in, want := range map[string]Config{
		"weaviate://k%40y@h":            {URL: "http://h:8080", APIKey: "k@y"},
		"weaviates://h?api_key=x":       {URL: "https://h:443", APIKey: "x"},
		"weaviate://[::1]:9?timeout=2s": {URL: "http://[::1]:9", Timeout: 2 * time.Second},
		"http://h:1?tls=true":           {URL: "https://h:1"},
	} {
		c, err := ParseConfig(in)
		if err != nil || c.URL != want.URL || c.APIKey != want.APIKey || c.Timeout != want.Timeout {
			t.Errorf("%s: %+v, %v", in, c, err)
		}
	}
	for _, bad := range []string{"h:8080", "pg://h", "weaviate://", "weaviate://h:0", "weaviate://h/x", "weaviate://h?x=1", "weaviate://h?tls=no", "weaviate://%zz@h"} {
		if _, err := ParseConfig(bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%s: %v", bad, err)
		}
	}
	if _, err := ParseConfig("weaviate://hunter2@h?x=1"); strings.Contains(err.Error(), "hunter2") {
		t.Error("the error quotes the key")
	}
}

func TestQuery(t *testing.T) {
	d := 0.5
	q, err := (&GetRequest{
		Class: "Article", Properties: []string{"title"}, Additional: []string{"distance", "id"},
		NearVector: &NearVector{Vector: []float32{1, 0.5}, Distance: &d},
		Where:      And(Eq("title", `a"b`), ContainsAny("tags", []string{"x"}), Gt("n", 1.5)),
		Limit:      3, Tenant: "t",
	}).query()
	if err != nil {
		t.Fatal(err)
	}
	want := `{Get{Article(nearVector:{vector:[1,0.5] distance:0.5 } where:{operator:And,operands:[{operator:Equal,path:["title"],valueText:"a\"b"},{operator:ContainsAny,path:["tags"],valueText:["x"]},{operator:GreaterThan,path:["n"],valueNumber:1.5}]} limit:3 tenant:"t"){title _additional{id distance}}}}`
	if q != want {
		t.Errorf("query =\n%s\nwant\n%s", q, want)
	}
	nan := math.NaN()
	for name, r := range map[string]GetRequest{
		"class":       {Class: "A{b}"},
		"property":    {Class: "A", Properties: []string{"x y"}},
		"additional":  {Class: "A", Additional: []string{"id}"}},
		"two":         {Class: "A", BM25: &BM25{}, NearVector: &NearVector{}},
		"nan vector":  {Class: "A", NearVector: &NearVector{Vector: []float32{float32(nan)}}},
		"nan dist":    {Class: "A", NearVector: &NearVector{Distance: &nan}},
		"object id":   {Class: "A", NearObject: &NearObject{ID: "x\"}"}},
		"after":       {Class: "A", After: "nope"},
		"fusion":      {Class: "A", Hybrid: &Hybrid{FusionType: "x}"}},
		"op":          {Class: "A", Where: &Where{Operator: "Drop", Path: []string{"x"}, Value: 1}},
		"no path":     {Class: "A", Where: &Where{Operator: "Equal", Value: 1}},
		"empty and":   {Class: "A", Where: And()},
		"nil operand": {Class: "A", Where: And(nil)},
		"value type":  {Class: "A", Where: Eq("x", struct{}{})},
		"nan value":   {Class: "A", Where: Eq("x", nan)},
		"nan array":   {Class: "A", Where: ContainsAny("x", []float64{nan})},
	} {
		if _, err := r.query(); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	deep := Eq("x", 1)
	for range 40 {
		deep = And(deep)
	}
	if _, err := (&GetRequest{Class: "A", Where: deep}).query(); err == nil {
		t.Error("a deep filter was accepted")
	}
	if _, err := deep.json(); err == nil {
		t.Error("a deep filter was accepted for REST")
	}
}

func TestUUID(t *testing.T) {
	if uuid("6B7F2D5C-3a1e-4f0a-9b8c-2d1e0f3a4b5c") != nil {
		t.Error("a valid UUID was refused")
	}
	for _, bad := range []string{"", "6b7f2d5c-3a1e-4f0a-9b8c-2d1e0f3a4b5", "6b7f2d5c-3a1e-4f0a-9b8c-2d1e0f3a4b5g", "6b7f2d5c/3a1e-4f0a-9b8c-2d1e0f3a4b5c", "6b7f2d5c-3a1e-4f0a-9b8c-2d1e0f3a4b\x10c"} {
		if uuid(bad) == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestHostileServer(t *testing.T) {
	var leaked atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			leaked.Store(true)
		}
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/meta":
			http.Redirect(w, r, other.URL+"/steal", http.StatusFound)
		case "/v1/schema":
			io.WriteString(w, `{"classes":[`+strings.Repeat(`{"class":"x"},`, 200)+`{}]}`)
		case "/v1/graphql":
			w.WriteHeader(500)
			io.WriteString(w, strings.Repeat("e", 900))
		case "/v1/batch/objects":
			io.WriteString(w, `[]`)
		}
	}))
	defer srv.Close()
	c, _ := NewClient(Config{URL: srv.URL, APIKey: "secret", MaxResponseSize: 1024})
	defer c.Close()
	c.Meta(t.Context())
	if leaked.Load() {
		t.Error("the key followed a redirect to another host")
	}
	if _, err := c.Classes(t.Context()); !errors.Is(err, ErrResponseTooLarge) {
		t.Errorf("large: %v", err)
	}
	_, err := c.GraphQL(t.Context(), "{}", nil)
	var e *Error
	if !errors.As(err, &e) || e.Status != 500 || len(e.Error()) > 600 {
		t.Errorf("trimmed error: %d bytes, %v", len(err.Error()), err)
	}
	if _, err := c.BatchCreate(t.Context(), []Object{{Class: "A"}}); err == nil || !strings.Contains(err.Error(), "has 0 results") {
		t.Errorf("short batch: %v", err)
	}
}

func FuzzQueryQuoting(f *testing.F) {
	f.Add(`x"}) { Get { Other } } #`)
	f.Add("\\\x00 ")
	f.Fuzz(func(t *testing.T, s string) {
		build := func(v string) (string, error) {
			return (&GetRequest{Class: "A", BM25: &BM25{Query: v}, Where: Or(Eq("p", v), Like("q", v)), Tenant: v}).query()
		}
		q, err := build(s)
		if err != nil || s == "" {
			return
		}
		ref, _ := build("x")
		if strings.Contains(ref, quoteGQL(s)) {
			// s is part of the query anyway, such as a path.
			return
		}
		// The value only ever appears quoted: put a plain one in its place
		// and the query is the same as one built with it.
		if got := strings.ReplaceAll(q, quoteGQL(s), quoteGQL("x")); got != ref {
			t.Fatalf("%q changed the query:\n%s", s, q)
		}
	})
}

func FuzzParseConfig(f *testing.F) {
	f.Add("weaviate://k@h:1?tls=insecure&timeout=3")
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
