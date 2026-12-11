// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// BenchmarkPage1000 decodes a page of 1000 rows and reads them, with Values
// as a generic caller does, and with Scan into typed destinations. The page
// itself, decoded with encoding/json, costs a few allocations of its own.
func BenchmarkPage1000(b *testing.B) {
	var page strings.Builder
	page.WriteString(`{"id":"q","columns":[{"name":"n","type":"bigint"},{"name":"s","type":"varchar"},{"name":"f","type":"double"},{"name":"t","type":"timestamp(3)"}],"data":[`)
	for i := range 1000 {
		if i > 0 {
			page.WriteByte(',')
		}
		page.WriteString(`[123456,"a string value",1.5,"2026-01-02 03:04:05.123"]`)
	}
	page.WriteString(`],"stats":{"state":"FINISHED"}}`)
	data := []byte(page.String())
	run := func(b *testing.B, read func(*Rows) error) {
		b.SetBytes(int64(len(data)))
		b.ReportAllocs()
		for b.Loop() {
			var resp response
			dec := json.NewDecoder(strings.NewReader(string(data)))
			dec.UseNumber()
			if err := dec.Decode(&resp); err != nil {
				b.Fatal(err)
			}
			r := &Rows{closed: false}
			r.page(&resp)
			n := 0
			for len(r.data) > 0 && r.Next() {
				if err := read(r); err != nil {
					b.Fatal(err)
				}
				n++
			}
			if r.err != nil || n != 1000 {
				b.Fatal(n, r.err)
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
			n  int64
			s  string
			f  float64
			at time.Time
		)
		run(b, func(r *Rows) error { return r.Scan(&n, &s, &f, &at) })
	})
}
