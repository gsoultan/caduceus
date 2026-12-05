// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package druid

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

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
	b.ReportAllocs()
	for b.Loop() {
		rows, err := c.Query(b.Context(), "SELECT 1")
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for rows.Next() {
			n++
		}
		if err := rows.Close(); err != nil || n != 1000 {
			b.Fatal(n, err)
		}
	}
}
