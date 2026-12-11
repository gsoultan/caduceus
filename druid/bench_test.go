// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package druid

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// BenchmarkRows1000 reads 1000 rows from a test server, with Values as a
// generic caller does, and with Scan into typed destinations. Each query
// costs a few dozen allocations of its own, for the request and response.
func BenchmarkRows1000(b *testing.B) {
	var body strings.Builder
	body.WriteString(`["__time","n","s","f"]` + "\n")
	body.WriteString(`["LONG","LONG","STRING","DOUBLE"]` + "\n")
	body.WriteString(`["TIMESTAMP","BIGINT","VARCHAR","DOUBLE"]` + "\n")
	for range 1000 {
		body.WriteString(`["2026-01-02T03:04:05.000Z",123456,"a string value",1.5]` + "\n")
	}
	body.WriteString("\n")
	data := body.String()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, data)
	}))
	defer srv.Close()
	c, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	run := func(b *testing.B, read func(*Rows) error) {
		b.ReportAllocs()
		for b.Loop() {
			rows, err := c.Query(b.Context(), "SELECT 1")
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for rows.Next() {
				if err := read(rows); err != nil {
					b.Fatal(err)
				}
				n++
			}
			if err := rows.Close(); err != nil || n != 1000 {
				b.Fatal(n, err)
			}
		}
	}
	b.Run("Values", func(b *testing.B) {
		run(b, func(r *Rows) error {
			if len(r.Values()) != 4 {
				b.Fatal("short row")
			}
			return nil
		})
	})
	b.Run("Scan", func(b *testing.B) {
		var (
			at time.Time
			n  int64
			s  string
			f  float64
		)
		run(b, func(r *Rows) error { return r.Scan(&at, &n, &s, &f) })
	})
}
