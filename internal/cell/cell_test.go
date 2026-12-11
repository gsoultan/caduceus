// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cell

import (
	"database/sql"
	"math"
	"testing"
	"time"
)

func TestScan(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var c Cell

	c.SetInt(math.MaxInt32 + 1)
	var i32 int32
	var i64 int64
	var f float64
	if c.Scan(&i32) {
		t.Fatal("Scan put an int64 out of int32's range into an int32")
	}
	if !c.Scan(&i64) || i64 != math.MaxInt32+1 || !c.Scan(&f) || f != math.MaxInt32+1 {
		t.Fatal(i64, f)
	}
	var s string
	if c.Scan(&s) {
		t.Fatal("Scan formatted an int into a string; the driver does that")
	}

	c.SetText([]byte("abc"))
	var raw sql.RawBytes
	if !c.Scan(&s) || s != "abc" || !c.Scan(&raw) || string(raw) != "abc" {
		t.Fatal(s, raw)
	}
	buf := &raw[0]
	c.SetText([]byte("xy"))
	if !c.Scan(&raw) || string(raw) != "xy" || &raw[0] != buf {
		t.Fatal("RawBytes did not reuse its bytes")
	}
	c.SetText(nil)
	if !c.Scan(&raw) || raw == nil || len(raw) != 0 {
		t.Fatalf("empty text into RawBytes = %#v, want empty, not nil", raw)
	}
	c.SetNull()
	if !c.Scan(&raw) || raw != nil {
		t.Fatalf("NULL into RawBytes = %#v, want nil", raw)
	}
	if c.Scan(&s) || c.Scan(&i64) {
		t.Fatal("Scan took NULL into a non-pointer; the driver refuses that")
	}
	ns := sql.NullString{String: "old", Valid: true}
	if !c.Scan(&ns) || ns.Valid || ns.String != "" {
		t.Fatal(ns)
	}

	c.SetTime(at)
	var nt sql.NullTime
	if !c.Scan(&nt) || !nt.Valid || !nt.Time.Equal(at) {
		t.Fatal(nt)
	}

	c.SetAny([]any{int64(1)})
	var a any
	if c.Scan(&a) {
		t.Fatal("Scan took *any; the driver does that")
	}
	if v, ok := c.Value().([]any); !ok || len(v) != 1 {
		t.Fatalf("Value = %#v", c.Value())
	}
	c.SetAny(nil)
	if c.Kind != Null || c.Value() != nil {
		t.Fatal("SetAny(nil) is not NULL")
	}

	c.SetBytes([]byte{})
	if b, ok := c.Value().([]byte); !ok || b == nil {
		t.Fatalf("empty bytes Value = %#v, want empty, not nil", c.Value())
	}
}
