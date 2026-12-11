// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"fmt"
	"testing"

	pb "github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// The benchmarks run each operation twice: through this package (Caduceus)
// and on Pebble's own API (Raw), on the same in-memory store, so what is
// measured is what the wrapper adds: the open/closed guard, the context
// check, and nothing else.

const benchKeys = 10_000

func benchDB(b *testing.B) *DB {
	b.Helper()
	db, err := Open(ctx, "pebble://?memory=true&sync=false")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	value := []byte("a value of a modest length, as most are")
	for i := range benchKeys {
		if err := db.Set(ctx, fmt.Appendf(nil, "user:%05d", i), value); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(ctx); err != nil {
		b.Fatal(err)
	}
	return db
}

func BenchmarkGet(b *testing.B) {
	db := benchDB(b)
	key := []byte("user:05000")
	buf := make([]byte, 0, 64)
	b.Run("Caduceus/AppendGet", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			if buf, err = db.AppendGet(ctx, buf[:0], key); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Raw/Get+append", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			v, closer, err := db.db.Get(key)
			if err != nil {
				b.Fatal(err)
			}
			buf = append(buf[:0], v...)
			closer.Close()
		}
	})
	b.Run("Caduceus/Get", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := db.Get(ctx, key); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Raw/Get+copy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			v, closer, err := db.db.Get(key)
			if err != nil {
				b.Fatal(err)
			}
			_ = append([]byte(nil), v...)
			closer.Close()
		}
	})
}

func BenchmarkGetParallel(b *testing.B) {
	db := benchDB(b)
	keys := make([][]byte, benchKeys)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "user:%05d", i)
	}
	b.Run("Caduceus", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			buf := make([]byte, 0, 64)
			i := 0
			for pb.Next() {
				buf, _ = db.AppendGet(ctx, buf[:0], keys[i%benchKeys])
				i++
			}
		})
	})
	b.Run("Raw", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(p *testing.PB) {
			buf := make([]byte, 0, 64)
			i := 0
			for p.Next() {
				if v, closer, err := db.db.Get(keys[i%benchKeys]); err == nil {
					buf = append(buf[:0], v...)
					closer.Close()
				}
				i++
			}
		})
	})
}

func BenchmarkSet(b *testing.B) {
	db := benchDB(b)
	key, value := []byte("user:05000"), []byte("a new value")
	b.Run("Caduceus", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := db.Set(ctx, key, value); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Raw", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := db.db.Set(key, value, pb.NoSync); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkBatch100(b *testing.B) {
	db := benchDB(b)
	keys := make([][]byte, 100)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "user:%05d", i*7)
	}
	value := []byte("a new value")
	b.Run("Caduceus", func(b *testing.B) {
		batch, _ := db.NewBatch(ctx)
		defer batch.Close()
		b.ReportAllocs()
		for b.Loop() {
			for _, k := range keys {
				batch.Set(k, value)
			}
			if err := batch.Commit(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Raw", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			batch := db.db.NewBatch()
			for _, k := range keys {
				batch.Set(k, value, nil)
			}
			if err := batch.Commit(pb.NoSync); err != nil {
				b.Fatal(err)
			}
			batch.Close()
		}
	})
}

func BenchmarkScan100(b *testing.B) {
	db := benchDB(b)
	prefix := []byte("user:012")
	upper := []byte("user:013")
	var n int
	b.Run("Caduceus", func(b *testing.B) {
		visit := func(_, v []byte) error { n += len(v); return nil }
		b.ReportAllocs()
		for b.Loop() {
			if err := db.Scan(ctx, Range{Prefix: prefix}, visit); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Raw", func(b *testing.B) {
		opts := &pb.IterOptions{LowerBound: prefix, UpperBound: upper}
		b.ReportAllocs()
		for b.Loop() {
			it, err := db.db.NewIter(opts)
			if err != nil {
				b.Fatal(err)
			}
			for ok := it.First(); ok; ok = it.Next() {
				v, err := it.ValueAndErr()
				if err != nil {
					b.Fatal(err)
				}
				n += len(it.Key()) + len(v)
			}
			it.Close()
		}
	})
}

func BenchmarkHasMissing(b *testing.B) {
	db := benchDB(b)
	key := []byte("nobody")
	b.Run("Caduceus", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			db.Has(ctx, key)
		}
	})
	b.Run("Raw", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, closer, err := db.db.Get(key); err == nil {
				closer.Close()
			}
		}
	})
}

// BenchmarkDefaults compares this package's defaults with Pebble's own on
// the same data: 200,000 keys written in ten runs, each flushed, so reads
// cross several tables. Bloom filters let a read skip the tables that cannot
// hold its key, which is most of them for a key that is not there; zstd on
// the lowest levels and the newest format shrink the tables.
func BenchmarkDefaults(b *testing.B) {
	fill := func(b *testing.B, set func(k, v []byte), flush func()) {
		value := []byte("a value of a modest length, as most are, with some repetition in it")
		for run := range 10 {
			for i := run; i < 200_000; i += 10 {
				set(fmt.Appendf(nil, "user:%07d", i), value)
			}
			flush()
		}
	}
	ours, err := Open(ctx, "pebble://?memory=true&sync=false")
	if err != nil {
		b.Fatal(err)
	}
	defer ours.Close()
	fill(b, func(k, v []byte) { ours.Set(ctx, k, v) }, func() { ours.Flush(ctx) })
	raw, err := pb.Open("", &pb.Options{FS: vfs.NewMem()})
	if err != nil {
		b.Fatal(err)
	}
	defer raw.Close()
	fill(b, func(k, v []byte) { raw.Set(k, v, pb.NoSync) }, func() { raw.Flush() })

	m, _ := ours.Metrics(ctx)
	b.Logf("tables: caduceus %d bytes in %d files, pebble defaults %d bytes in %d files",
		m.Total().TablesSize, m.Total().TablesCount, raw.Metrics().Total().TablesSize, raw.Metrics().Total().TablesCount)

	hit, miss := []byte("user:0123457"), []byte("user:0123457x")
	buf := make([]byte, 0, 128)
	for _, tt := range []struct {
		name string
		key  []byte
	}{{"Hit", hit}, {"Miss", miss}} {
		b.Run(tt.name+"/Caduceus", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				buf, _ = ours.AppendGet(ctx, buf[:0], tt.key)
			}
		})
		b.Run(tt.name+"/PebbleDefaults", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if v, closer, err := raw.Get(tt.key); err == nil {
					buf = append(buf[:0], v...)
					closer.Close()
				}
			}
		})
	}
}
