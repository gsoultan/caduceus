// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package elastic

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestDotSegmentID deletes a document whose ID is "..". Its path must not
// hold a dot segment, which a proxy on the way would resolve to the index's
// own path, and the request then delete the index.
func TestDotSegmentID(t *testing.T) {
	for in, want := range map[string]string{"..": "/i/_doc/%2E%2E", ".": "/i/_doc/%2E", "...": "/i/_doc/...", "a/b": "/i/_doc/a%2Fb"} {
		if got := escape("i", "_doc", in); got != want {
			t.Errorf("%q: %s, want %s", in, got, want)
		}
	}
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.EscapedPath()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"result":"deleted"}`))
	}))
	defer srv.Close()
	c, err := NewClient(Config{Addresses: []string{srv.URL}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Delete(context.Background(), "i", "..", RefreshDefault); err != nil {
		t.Fatal(err)
	}
	if path != "/i/_doc/%2E%2E" {
		t.Fatalf("DELETE %s", path)
	}
}
