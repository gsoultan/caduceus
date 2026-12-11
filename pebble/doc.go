// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package pebble opens a Pebble store (github.com/cockroachdb/pebble), the
// embedded key-value engine under CockroachDB, behind the same kind of
// connection string and context-first API as caduceus's network drivers. It
// is a module of its own, so that only a program that asks for Pebble
// downloads it; caduceus itself still requires nothing.
//
//	db, err := pebble.Open(ctx, "pebble:///var/lib/app/kv?cache_size=256MiB")
//	if err != nil {
//		return err
//	}
//	defer db.Close()
//
//	err = db.Set(ctx, []byte("user:1"), []byte("ada"))
//	buf, err = db.AppendGet(ctx, buf[:0], []byte("user:1")) // no allocation
//	err = db.Scan(ctx, pebble.Range{Prefix: []byte("user:")}, func(k, v []byte) error {
//		return nil // k and v are valid until fn returns
//	})
//
// What Pebble itself would panic on, this package returns as an error: any
// call after Close is ErrClosed, a batch past Pebble's 4 GiB limit is
// ErrTooLarge, and an iterator used after Close reports nothing. Close waits
// for the calls in flight and refuses, with ErrOpenHandles, while an
// Iterator, Snapshot or Batch is still open, since Pebble cannot close under
// them.
//
// The hot paths allocate nothing of their own: AppendGet, GetFunc, Has, Set,
// Delete, forward Scans and a Batch's writes and Commit. (A read that reaches
// a table on disk costs one 16-byte allocation inside Pebble, as Pebble's own
// Get does, and a reverse scan 8 bytes.) Get returns a copy of the value, the
// one allocation it adds.
//
// The defaults are chosen for reads and space where Pebble's are not: a 64
// MiB block cache (Pebble's 8 MiB is less than its memtables reserve from it,
// so nothing is cached and every read decompresses its blocks again), a
// 10-bit Bloom filter on every table, zstd on the two lowest levels, and the
// newest table format for a new store.
package pebble
