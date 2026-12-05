// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package elastic

import (
	"compress/gzip"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("elasticsearchs://us%40r:p%3Ass@es1,es2:9300/prefix?compress=1&insecure=true")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Addresses) != 2 || c.Addresses[0] != "https://es1:9200/prefix" || c.Addresses[1] != "https://es2:9300/prefix" {
		t.Errorf("addresses = %v", c.Addresses)
	}
	if c.Username != "us@r" || c.Password != "p:ss" || !c.CompressRequestBody || c.TLS == nil || !c.TLS.InsecureSkipVerify {
		t.Errorf("config = %+v", c)
	}
	for _, bad := range []string{"", "ftp://h", "http://", "http://a,,b", "http://h?nope=1", "http://u:%zz@h"} {
		if _, err := ParseConfig(bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%q = %v", bad, err)
		}
	}
	if _, err := ParseConfig("http://u:s3cret%zz@h"); err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("the error quotes the password: %v", err)
	}
	if _, err := NewClient(Config{Addresses: []string{"http://u:s3cret@h"}}); err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("NewClient quotes the password: %v", err)
	}
}

func FuzzParseConfig(f *testing.F) {
	f.Add("https://u:p@a,b:1/x?compress=true")
	f.Fuzz(func(t *testing.T, s string) {
		if c, err := ParseConfig(s); err == nil {
			if _, err := NewClient(*c); err != nil && !strings.Contains(err.Error(), "invalid address") {
				t.Fatal(err)
			}
		}
	})
}

func TestRetries(t *testing.T) {
	var calls atomic.Int32
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(503)
		io.WriteString(w, `{"error":{"type":"unavailable","reason":"busy"},"status":503}`)
	}))
	defer unavailable.Close()
	var got atomic.Int32
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Add(1)
		if r.Header.Get("Authorization") != "ApiKey k" {
			w.WriteHeader(401)
			return
		}
		if r.Header.Get("Content-Encoding") == "gzip" {
			zr, err := gzip.NewReader(r.Body)
			if err != nil {
				w.WriteHeader(400)
				return
			}
			body, _ := io.ReadAll(zr)
			if !strings.HasPrefix(string(body), `{"big":"`) {
				w.WriteHeader(400)
				return
			}
		}
		io.WriteString(w, `{"result":"created","_id":"1"}`)
	}))
	defer ok.Close()
	c, err := NewClient(Config{Addresses: []string{unavailable.URL, ok.URL}, APIKey: "k", CompressRequestBody: true})
	if err != nil {
		t.Fatal(err)
	}
	// A PUT is retried on the next node after a 503.
	w, err := c.Index(t.Context(), "i", "1", map[string]any{"big": strings.Repeat("x", 4000)}, RefreshDefault)
	if err != nil || w.Result != "created" {
		t.Fatalf("PUT = %+v, %v", w, err)
	}
	// The 503 node is now passed over, so the next POST goes to the live one first.
	if _, err := c.Index(t.Context(), "i", "", map[string]any{"a": 1}, RefreshDefault); err != nil {
		t.Fatalf("POST = %v", err)
	}
	// A POST that reached a node answering 503 is not sent again.
	c2, _ := NewClient(Config{Addresses: []string{unavailable.URL, ok.URL}, APIKey: "k"})
	before := got.Load()
	_, err = c2.Index(t.Context(), "i", "", map[string]any{"a": 1}, RefreshDefault)
	var e *Error
	if !errors.As(err, &e) || e.Status != 503 || e.Type != "unavailable" || got.Load() != before {
		t.Fatalf("POST to a 503 = %v, %d tries elsewhere", err, got.Load()-before)
	}
}

func TestResponseLimit(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"x":"`+strings.Repeat("y", 2000)+`"}`)
	}))
	defer s.Close()
	c, _ := NewClient(Config{Addresses: []string{s.URL}, MaxResponseSize: 1000})
	if _, err := c.Info(t.Context()); !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("an oversized response = %v", err)
	}
}

func TestParseError(t *testing.T) {
	e := parseError(404, []byte(`{"error":{"root_cause":[{"type":"index_not_found_exception","reason":"no such index [x]"}],"type":"index_not_found_exception","reason":"no such index [x]"},"status":404}`))
	if e.Type != "index_not_found_exception" || e.RootCause != "" || !IsNotFound(e) {
		t.Errorf("= %+v", e)
	}
	e = parseError(400, []byte(`{"error":"Incorrect HTTP method"}`))
	if e.Reason != "Incorrect HTTP method" {
		t.Errorf("string error = %+v", e)
	}
	e = parseError(502, []byte(`<html>bad gateway</html>`))
	if e.Error() != "elastic: 502 Bad Gateway" {
		t.Errorf("HTML error = %q", e.Error())
	}
}
