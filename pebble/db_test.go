// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	pb "github.com/cockroachdb/pebble/v2"
)

var ctx = context.Background()

func openMem(t testing.TB) *DB {
	t.Helper()
	db, err := Open(ctx, "pebble://?memory=true")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func mustSet(t testing.TB, db *DB, k, v string) {
	t.Helper()
	if err := db.Set(ctx, []byte(k), []byte(v)); err != nil {
		t.Fatal(err)
	}
}

func TestGetSetDelete(t *testing.T) {
	db := openMem(t)
	if _, err := db.Get(ctx, []byte("a")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get of nothing: %v", err)
	}
	key, val := []byte("a"), []byte("one")
	if err := db.Set(ctx, key, val); err != nil {
		t.Fatal(err)
	}
	// The store keeps its own copy.
	key[0], val[0] = 'z', 'z'
	got, err := db.Get(ctx, []byte("a"))
	if err != nil || string(got) != "one" {
		t.Fatalf("Get: %q, %v", got, err)
	}
	// And so does the caller.
	got[0] = 'X'
	if again, _ := db.Get(ctx, []byte("a")); string(again) != "one" {
		t.Fatalf("changing Get's result changed the store: %q", again)
	}
	if ok, err := db.Has(ctx, []byte("a")); !ok || err != nil {
		t.Fatalf("Has: %v, %v", ok, err)
	}
	if ok, err := db.Has(ctx, []byte("b")); ok || err != nil {
		t.Fatalf("Has of nothing: %v, %v", ok, err)
	}
	dst := []byte("prefix:")
	dst, err = db.AppendGet(ctx, dst, []byte("a"))
	if err != nil || string(dst) != "prefix:one" {
		t.Fatalf("AppendGet: %q, %v", dst, err)
	}
	if out, err := db.AppendGet(ctx, dst, []byte("b")); !errors.Is(err, ErrNotFound) || string(out) != "prefix:one" {
		t.Fatalf("AppendGet of nothing: %q, %v", out, err)
	}
	if err := db.Delete(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete(ctx, []byte("a")); err != nil {
		t.Fatalf("deleting twice: %v", err)
	}
	if _, err := db.Get(ctx, []byte("a")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after Delete: %v", err)
	}
	// An empty key and an empty value are both allowed.
	if err := db.Set(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get(ctx, []byte{}); err != nil || len(v) != 0 || v == nil {
		t.Fatalf("empty value: %q (nil %v), %v", v, v == nil, err)
	}
}

func TestGetFunc(t *testing.T) {
	db := openMem(t)
	mustSet(t, db, "k", "v")
	var seen string
	if err := db.GetFunc(ctx, []byte("k"), func(v []byte) error { seen = string(v); return nil }); err != nil || seen != "v" {
		t.Fatalf("GetFunc: %q, %v", seen, err)
	}
	boom := errors.New("boom")
	if err := db.GetFunc(ctx, []byte("k"), func([]byte) error { return boom }); err != boom {
		t.Fatalf("GetFunc's error: %v", err)
	}
	if err := db.GetFunc(ctx, []byte("x"), func([]byte) error { t.Fatal("called"); return nil }); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetFunc of nothing: %v", err)
	}
	// A panic in fn releases the value and the DB: Close then succeeds.
	func() {
		defer func() { recover() }()
		db.GetFunc(ctx, []byte("k"), func([]byte) error { panic("fn") })
	}()
	if err := db.Close(); err != nil {
		t.Fatalf("Close after a panicking GetFunc: %v", err)
	}
}

func TestDeleteRangeAndCompact(t *testing.T) {
	db := openMem(t)
	for i := range 100 {
		mustSet(t, db, fmt.Sprintf("k%03d", i), "v")
	}
	if err := db.DeleteRange(ctx, []byte("k010"), []byte("k090")); err != nil {
		t.Fatal(err)
	}
	// Empty and backwards ranges are nothing to do.
	if err := db.DeleteRange(ctx, []byte("k5"), []byte("k5")); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteRange(ctx, []byte("k9"), []byte("k0")); err != nil {
		t.Fatal(err)
	}
	if n := count(t, db, Range{}); n != 20 {
		t.Fatalf("%d keys left, want 20", n)
	}
	if err := db.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(ctx, []byte("k"), []byte("l")); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(ctx, []byte("l"), []byte("k")); err != nil {
		t.Fatalf("backwards Compact: %v", err)
	}
	if n := count(t, db, Range{}); n != 20 {
		t.Fatalf("%d keys after compacting, want 20", n)
	}
	m, err := db.Metrics(ctx)
	if err != nil || m == nil {
		t.Fatalf("Metrics: %v", err)
	}
}

func count(t testing.TB, db *DB, r Range) int {
	t.Helper()
	n := 0
	if err := db.Scan(ctx, r, func(_, _ []byte) error { n++; return nil }); err != nil {
		t.Fatal(err)
	}
	return n
}

func keys(t testing.TB, scan func(Range, func(k, v []byte) error) error, r Range) []string {
	t.Helper()
	var out []string
	if err := scan(r, func(k, _ []byte) error { out = append(out, string(k)); return nil }); err != nil {
		t.Fatal(err)
	}
	return out
}

func iterKeys(t testing.TB, db *DB, r Range) []string {
	t.Helper()
	it, err := db.NewIterator(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for it.Next() {
		out = append(out, string(it.Key()))
		if string(it.Value()) != "v"+string(it.Key()) {
			t.Fatalf("value of %q: %q", it.Key(), it.Value())
		}
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestScanRanges(t *testing.T) {
	db := openMem(t)
	for _, k := range []string{"a", "ab", "abc", "ab\xff", "ab\xff\xff", "ac", "b", "\xff", "\xff\xff"} {
		mustSet(t, db, k, "v"+k)
	}
	tests := []struct {
		r    Range
		want string
	}{
		{Range{}, "a ab abc ab\xff ab\xff\xff ac b \xff \xff\xff"},
		{Range{Prefix: []byte("ab")}, "ab abc ab\xff ab\xff\xff"},
		{Range{Prefix: []byte("ab\xff")}, "ab\xff ab\xff\xff"},
		{Range{Prefix: []byte("\xff")}, "\xff \xff\xff"},
		{Range{Prefix: []byte("zz")}, ""},
		{Range{Lower: []byte("ab"), Upper: []byte("b")}, "ab abc ab\xff ab\xff\xff ac"},
		{Range{Lower: []byte("abc"), Prefix: []byte("ab")}, "abc ab\xff ab\xff\xff"},
		{Range{Upper: []byte("abc"), Prefix: []byte("ab")}, "ab"},
		{Range{Lower: []byte("b"), Prefix: []byte("a")}, ""},
		{Range{Lower: []byte("b"), Upper: []byte("a")}, ""},
		{Range{Prefix: []byte("ab"), Reverse: true}, "ab\xff\xff ab\xff abc ab"},
		{Range{Limit: 2}, "a ab"},
		{Range{Limit: 2, Reverse: true}, "\xff\xff \xff"},
	}
	snap, err := db.NewSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	for _, tt := range tests {
		dbScan := func(r Range, fn func(k, v []byte) error) error { return db.Scan(ctx, r, fn) }
		snapScan := func(r Range, fn func(k, v []byte) error) error { return snap.Scan(ctx, r, fn) }
		for name, got := range map[string][]string{
			"Scan":          keys(t, dbScan, tt.r),
			"Iterator":      iterKeys(t, db, tt.r),
			"Snapshot.Scan": keys(t, snapScan, tt.r),
		} {
			if s := fmt.Sprint(got); s != "["+tt.want+"]" {
				t.Errorf("%s %+v: %q, want %q", name, tt.r, s, "["+tt.want+"]")
			}
		}
	}
}

func TestScanStops(t *testing.T) {
	db := openMem(t)
	for i := range 1000 {
		mustSet(t, db, fmt.Sprintf("k%04d", i), "v")
	}
	n := 0
	if err := db.Scan(ctx, Range{}, func(_, _ []byte) error {
		n++
		if n == 10 {
			return ErrStop
		}
		return nil
	}); err != nil || n != 10 {
		t.Fatalf("ErrStop: %d keys, %v", n, err)
	}
	boom := errors.New("boom")
	if err := db.Scan(ctx, Range{}, func(_, _ []byte) error { return boom }); err != boom {
		t.Fatalf("fn's error: %v", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	n = 0
	err := db.Scan(cctx, Range{}, func(_, _ []byte) error {
		if n++; n == 5 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || n > ctxCheckEvery {
		t.Fatalf("cancelled: %d keys, %v", n, err)
	}
	if err := db.Scan(cctx, Range{}, func(_, _ []byte) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("Scan with a done context: %v", err)
	}
	// A panic in fn closes the iterator: Close then succeeds.
	func() {
		defer func() { recover() }()
		db.Scan(ctx, Range{}, func(_, _ []byte) error { panic("fn") })
	}()
	if err := db.Close(); err != nil {
		t.Fatalf("Close after a panicking Scan: %v", err)
	}
}

func TestIteratorSeek(t *testing.T) {
	db := openMem(t)
	for _, k := range []string{"b", "d", "f", "h"} {
		mustSet(t, db, k, "v"+k)
	}
	it, err := db.NewIterator(ctx, Range{Lower: []byte("c")})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	for _, step := range []struct{ seek, want string }{
		{"e", "f"}, {"d", "d"}, {"a", "d"}, {"i", ""},
	} {
		it.Seek([]byte(step.seek))
		it.Next()
		if string(it.Key()) != step.want {
			t.Errorf("Seek(%q): %q, want %q", step.seek, it.Key(), step.want)
		}
	}
	rev, err := db.NewIterator(ctx, Range{Reverse: true, Upper: []byte("g")})
	if err != nil {
		t.Fatal(err)
	}
	defer rev.Close()
	for _, step := range []struct{ seek, want string }{
		{"e", "d"}, {"d", "d"}, {"z", "f"}, {"a", ""},
	} {
		rev.Seek([]byte(step.seek))
		rev.Next()
		if string(rev.Key()) != step.want {
			t.Errorf("reverse Seek(%q): %q, want %q", step.seek, rev.Key(), step.want)
		}
	}
	rev.Seek([]byte("f"))
	var got []string
	for rev.Next() {
		got = append(got, string(rev.Key()))
	}
	if fmt.Sprint(got) != "[f d b]" {
		t.Errorf("reverse after Seek: %v", got)
	}
}

func TestIteratorAfterClose(t *testing.T) {
	db := openMem(t)
	mustSet(t, db, "a", "va")
	it, err := db.NewIterator(ctx, Range{})
	if err != nil {
		t.Fatal(err)
	}
	if !it.Next() {
		t.Fatal("no key")
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("closing twice: %v", err)
	}
	if it.Next() || it.Key() != nil || it.Value() != nil {
		t.Fatal("the iterator reads after Close")
	}
	it.Seek([]byte("a"))
	if it.Next() {
		t.Fatal("the iterator reads after Close and Seek")
	}
	// An empty range opens nothing, and holds nothing open.
	empty, err := db.NewIterator(ctx, Range{Lower: []byte("b"), Upper: []byte("a")})
	if err != nil || empty.Next() {
		t.Fatalf("empty range: %v", err)
	}
	empty.Seek([]byte("a"))
	if empty.Next() {
		t.Fatal("empty range after Seek")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close with an empty iterator never closed: %v", err)
	}
	if err := empty.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotIsolation(t *testing.T) {
	db := openMem(t)
	mustSet(t, db, "a", "old")
	snap, err := db.NewSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mustSet(t, db, "a", "new")
	mustSet(t, db, "b", "new")
	if v, err := snap.Get(ctx, []byte("a")); err != nil || string(v) != "old" {
		t.Fatalf("snapshot Get: %q, %v", v, err)
	}
	if ok, _ := snap.Has(ctx, []byte("b")); ok {
		t.Fatal("the snapshot sees a later write")
	}
	if v, err := snap.AppendGet(ctx, nil, []byte("a")); err != nil || string(v) != "old" {
		t.Fatalf("snapshot AppendGet: %q, %v", v, err)
	}
	if err := snap.GetFunc(ctx, []byte("a"), func(v []byte) error {
		if string(v) != "old" {
			t.Fatalf("snapshot GetFunc: %q", v)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	it, err := snap.NewIterator(ctx, Range{})
	if err != nil {
		t.Fatal(err)
	}
	if err := snap.Close(); !errors.Is(err, ErrOpenHandles) {
		t.Fatalf("closing a snapshot with an open iterator: %v", err)
	}
	if err := db.Close(); !errors.Is(err, ErrOpenHandles) {
		t.Fatalf("closing a DB with an open snapshot: %v", err)
	}
	n := 0
	for it.Next() {
		n++
	}
	if n != 1 {
		t.Fatalf("the snapshot's iterator saw %d keys", n)
	}
	it.Close()
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("closing twice: %v", err)
	}
	if _, err := snap.Get(ctx, []byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close: %v", err)
	}
	if err := snap.Scan(ctx, Range{}, func(_, _ []byte) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Scan after Close: %v", err)
	}
	if _, err := snap.NewIterator(ctx, Range{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("NewIterator after Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBatch(t *testing.T) {
	db := openMem(t)
	mustSet(t, db, "gone", "v")
	b, err := db.NewBatch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b.Set([]byte("a"), []byte("1"))
	b.Set([]byte("b"), []byte("2"))
	b.Delete([]byte("gone"))
	b.DeleteRange([]byte("x"), []byte("w")) // empty: nothing
	if b.Count() != 3 || b.Size() == 0 {
		t.Fatalf("Count %d, Size %d", b.Count(), b.Size())
	}
	if ok, _ := db.Has(ctx, []byte("a")); ok {
		t.Fatal("a write is seen before Commit")
	}
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if b.Count() != 0 {
		t.Fatal("Commit did not empty the batch")
	}
	// Committing again, empty, is nothing; and the batch takes more.
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	b.Set([]byte("c"), []byte("3"))
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	b.Set([]byte("dropped"), []byte("x"))
	b.Reset()
	b.Set([]byte("dropped2"), []byte("x"))
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("closing twice: %v", err)
	}
	if err := b.Set([]byte("k"), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Set after Close: %v", err)
	}
	if err := b.Delete([]byte("k")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Delete after Close: %v", err)
	}
	if err := b.DeleteRange([]byte("a"), []byte("b")); !errors.Is(err, ErrClosed) {
		t.Fatalf("DeleteRange after Close: %v", err)
	}
	if err := b.Commit(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Commit after Close: %v", err)
	}
	b.Reset()
	if b.Count() != 0 || b.Size() != 0 {
		t.Fatal("a closed batch has writes")
	}
	if got := keys(t, func(r Range, fn func(k, v []byte) error) error { return db.Scan(ctx, r, fn) }, Range{}); fmt.Sprint(got) != "[a b c]" {
		t.Fatalf("after the batches: %v", got)
	}
}

func TestWrite(t *testing.T) {
	db := openMem(t)
	boom := errors.New("boom")
	err := db.Write(ctx, func(b *Batch) error {
		b.Set([]byte("a"), []byte("1"))
		return boom
	})
	if err != boom {
		t.Fatalf("Write's error: %v", err)
	}
	if ok, _ := db.Has(ctx, []byte("a")); ok {
		t.Fatal("a failed Write was committed")
	}
	func() {
		defer func() { recover() }()
		db.Write(ctx, func(b *Batch) error { b.Set([]byte("a"), nil); panic("fn") })
	}()
	if ok, _ := db.Has(ctx, []byte("a")); ok {
		t.Fatal("a panicking Write was committed")
	}
	if err := db.Write(ctx, func(b *Batch) error {
		b.Set([]byte("a"), []byte("1"))
		return b.DeleteRange([]byte("b"), []byte("c"))
	}); err != nil {
		t.Fatal(err)
	}
	if v, _ := db.Get(ctx, []byte("a")); string(v) != "1" {
		t.Fatalf("after Write: %q", v)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close after Writes: %v", err)
	}
}

func TestClosed(t *testing.T) {
	db := openMem(t)
	mustSet(t, db, "a", "1")
	b, _ := db.NewBatch(ctx)
	if err := db.Close(); !errors.Is(err, ErrOpenHandles) {
		t.Fatalf("Close with an open batch: %v", err)
	}
	// Still open.
	mustSet(t, db, "b", "2")
	b.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("closing twice: %v", err)
	}
	k := []byte("a")
	for name, err := range map[string]error{
		"Ping":        db.Ping(ctx),
		"Set":         db.Set(ctx, k, k),
		"Delete":      db.Delete(ctx, k),
		"DeleteRange": db.DeleteRange(ctx, []byte("a"), []byte("b")),
		"GetFunc":     db.GetFunc(ctx, k, func([]byte) error { return nil }),
		"Scan":        db.Scan(ctx, Range{}, func(_, _ []byte) error { return nil }),
		"Flush":       db.Flush(ctx),
		"Compact":     db.Compact(ctx, []byte("a"), []byte("b")),
		"Checkpoint":  db.Checkpoint(ctx, t.TempDir()+"/x"),
		"Write":       db.Write(ctx, func(*Batch) error { return nil }),
	} {
		if !errors.Is(err, ErrClosed) {
			t.Errorf("%s after Close: %v", name, err)
		}
	}
	if _, err := db.Get(ctx, k); !errors.Is(err, ErrClosed) {
		t.Errorf("Get after Close: %v", err)
	}
	if _, err := db.AppendGet(ctx, nil, k); !errors.Is(err, ErrClosed) {
		t.Errorf("AppendGet after Close: %v", err)
	}
	if _, err := db.Has(ctx, k); !errors.Is(err, ErrClosed) {
		t.Errorf("Has after Close: %v", err)
	}
	if _, err := db.NewIterator(ctx, Range{}); !errors.Is(err, ErrClosed) {
		t.Errorf("NewIterator after Close: %v", err)
	}
	if _, err := db.NewSnapshot(ctx); !errors.Is(err, ErrClosed) {
		t.Errorf("NewSnapshot after Close: %v", err)
	}
	if _, err := db.NewBatch(ctx); !errors.Is(err, ErrClosed) {
		t.Errorf("NewBatch after Close: %v", err)
	}
	if _, err := db.Metrics(ctx); !errors.Is(err, ErrClosed) {
		t.Errorf("Metrics after Close: %v", err)
	}
}

// TestCloseUnderLoad closes the DB while goroutines read and write: none
// panics, and each call either works or reports ErrClosed.
func TestCloseUnderLoad(t *testing.T) {
	for range 20 {
		db, err := Open(ctx, "pebble://?memory=true&sync=false")
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		errs := make(chan error, 64)
		for g := range 8 {
			wg.Go(func() {
				var buf []byte
				k := []byte{byte(g)}
				for i := 0; ; i++ {
					var err error
					switch i % 5 {
					case 0:
						err = db.Set(ctx, k, k)
					case 1:
						buf, err = db.AppendGet(ctx, buf[:0], k)
						if errors.Is(err, ErrNotFound) {
							err = nil
						}
					case 2:
						err = db.Scan(ctx, Range{Limit: 10}, func(_, _ []byte) error { return nil })
					case 3:
						err = db.Write(ctx, func(b *Batch) error { return b.Set(k, k) })
					case 4:
						var it *Iterator
						if it, err = db.NewIterator(ctx, Range{}); err == nil {
							for it.Next() {
							}
							err = it.Close()
						}
					}
					if errors.Is(err, ErrClosed) {
						return
					}
					if err != nil {
						errs <- err
						return
					}
				}
			})
		}
		time.Sleep(2 * time.Millisecond)
		for {
			err := db.Close()
			if err == nil {
				break
			}
			if !errors.Is(err, ErrOpenHandles) {
				t.Fatal(err)
			}
			// A worker holds an iterator or batch for a moment; try again.
			time.Sleep(time.Microsecond)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
	}
}

func TestContext(t *testing.T) {
	db := openMem(t)
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := db.Set(cctx, []byte("a"), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Set with a done context: %v", err)
	}
	if _, err := db.Get(cctx, []byte("a")); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get with a done context: %v", err)
	}
	if _, err := Open(cctx, "pebble://?memory=true"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Open with a done context: %v", err)
	}
	//lint:ignore SA1012 a nil context is tolerated, not recommended
	if err := db.Set(nil, []byte("a"), nil); err != nil { //nolint:staticcheck
		t.Fatalf("Set with a nil context: %v", err)
	}
}

func TestOnDisk(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "kv")
	db, err := Open(ctx, "pebble://"+filepath.ToSlash(dir)+"?compression=good")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		mustSet(t, db, fmt.Sprintf("k%04d", i), string(bytes.Repeat([]byte("v"), 100)))
	}
	if err := db.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(t.TempDir(), "backup")
	if err := db.Checkpoint(ctx, backup); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopened, read only: the writes are there and new ones are refused.
	ro, err := NewDB(ctx, &Config{Dir: dir, ReadOnly: true, MustExist: true})
	if err != nil {
		t.Fatal(err)
	}
	if n := count(t, ro, Range{}); n != 1000 {
		t.Fatalf("%d keys after reopening", n)
	}
	if err := ro.Set(ctx, []byte("x"), nil); !errors.Is(err, pb.ErrReadOnly) {
		t.Fatalf("Set on a read-only store: %v", err)
	}
	if err := ro.Close(); err != nil {
		t.Fatal(err)
	}
	bk, err := NewDB(ctx, &Config{Dir: backup, MustExist: true})
	if err != nil {
		t.Fatal(err)
	}
	if n := count(t, bk, Range{}); n != 1000 {
		t.Fatalf("%d keys in the checkpoint", n)
	}
	bk.Close()
	if _, err := NewDB(ctx, &Config{Dir: filepath.Join(t.TempDir(), "none"), MustExist: true}); err == nil {
		t.Fatal("MustExist opened a store that is not there")
	}
	if _, err := NewDB(ctx, &Config{}); err == nil {
		t.Fatal("a Config with no directory opened")
	}
}

func TestCompressionSaves(t *testing.T) {
	size := func(c Compression) int64 {
		dir := t.TempDir()
		db, err := NewDB(ctx, &Config{Dir: dir, Compression: c, NoSync: true})
		if err != nil {
			t.Fatal(err)
		}
		v := bytes.Repeat([]byte("compressible text "), 20)
		for i := range 5000 {
			db.Set(ctx, fmt.Appendf(nil, "key%06d", i), v)
		}
		db.Flush(ctx)
		db.Compact(ctx, []byte("key"), []byte("kez"))
		db.Close()
		var n int64
		filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
			if err == nil && !info.IsDir() && filepath.Ext(info.Name()) == ".sst" {
				n += info.Size()
			}
			return nil
		})
		return n
	}
	none, good := size(CompressionNone), size(CompressionDefault)
	if good*4 > none {
		t.Fatalf("compressed tables %d bytes, uncompressed %d", good, none)
	}
}

func TestOptionsHook(t *testing.T) {
	called := false
	db, err := NewDB(ctx, &Config{InMemory: true, Options: func(o *pb.Options) { called = true; o.MemTableSize = 1 << 20 }})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if !called {
		t.Fatal("Options was not called")
	}
}
