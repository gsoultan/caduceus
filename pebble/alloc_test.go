// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"fmt"
	"testing"
)

// TestZeroAlloc holds the hot paths to no allocation per call, measured
// after a warm-up that fills Pebble's pools, on keys in the memtable: a read
// from a table costs 16 bytes inside Pebble, which BenchmarkGet shows its own
// Get pays too.
func TestZeroAlloc(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("allocation counts are not kept under -race or -short")
	}
	db, err := Open(ctx, "pebble://?memory=true&sync=false")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := range 1000 {
		db.Set(ctx, fmt.Appendf(nil, "user:%04d", i), []byte("some value of a modest length"))
	}
	key, value, missing, prefix := []byte("user:0500"), []byte("another value"), []byte("nobody"), []byte("user:01")
	buf := make([]byte, 0, 64)
	keep := func([]byte) error { return nil }
	visit := func(_, _ []byte) error { return nil }
	b, _ := db.NewBatch(ctx)
	defer b.Close()
	snap, _ := db.NewSnapshot(ctx)
	defer snap.Close()
	for _, tt := range []struct {
		name string
		fn   func()
	}{
		{"AppendGet", func() { buf, _ = db.AppendGet(ctx, buf[:0], key) }},
		{"GetFunc", func() { db.GetFunc(ctx, key, keep) }},
		{"Has", func() { db.Has(ctx, key) }},
		{"Has missing", func() { db.Has(ctx, missing) }},
		{"Set", func() { db.Set(ctx, key, value) }},
		{"Delete", func() { db.Delete(ctx, missing) }},
		{"Scan prefix", func() { db.Scan(ctx, Range{Prefix: prefix}, visit) }},
		{"Scan limit", func() { db.Scan(ctx, Range{Limit: 10}, visit) }},
		// Reverse scans are left out: Pebble's iterator copies a value
		// stepping back over it, 8 bytes a scan.
		{"Batch commit", func() {
			b.Set(key, value)
			b.Delete(missing)
			b.Commit(ctx)
		}},
		{"Snapshot AppendGet", func() { buf, _ = snap.AppendGet(ctx, buf[:0], key) }},
		{"Snapshot Scan", func() { snap.Scan(ctx, Range{Prefix: prefix}, visit) }},
	} {
		for range 100 {
			tt.fn()
		}
		if n := testing.AllocsPerRun(1000, tt.fn); n != 0 {
			t.Errorf("%s: %v allocations a call, want 0", tt.name, n)
		}
	}
}
