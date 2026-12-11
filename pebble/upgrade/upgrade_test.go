// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package upgrade

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	v1 "github.com/cockroachdb/pebble"
	v2 "github.com/cockroachdb/pebble/v2"
)

// writeV1 makes a store the way a program on Pebble v1 did by default: at
// FormatMostCompatible, which Pebble v2 refuses to open. Some keys are
// flushed to a table and some are left in the WAL, since an upgrade has to
// carry both.
func writeV1(t *testing.T, dir string, n int) {
	t.Helper()
	db, err := v1.Open(dir, &v1.Options{Logger: quiet{}})
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		if err := db.Set(fmt.Appendf(nil, "k%05d", i), []byte("v"), v1.Sync); err != nil {
			t.Fatal(err)
		}
		if i == n/2 {
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func countV2(t *testing.T, dir string) int {
	t.Helper()
	db, err := v2.Open(dir, &v2.Options{ErrorIfNotExists: true})
	if err != nil {
		t.Fatalf("Pebble v2 cannot open the store: %v", err)
	}
	defer db.Close()
	it, err := db.NewIter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	n := 0
	for it.First(); it.Valid(); it.Next() {
		n++
	}
	return n
}

func TestUpgradeMovesAV1StoreToAFormatV2Opens(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "kv")
	writeV1(t, dir, 1000)

	// The premise: without the upgrade, v2 refuses it.
	if db, err := v2.Open(dir, &v2.Options{ErrorIfNotExists: true}); err == nil {
		db.Close()
		t.Fatal("Pebble v2 opened a v1 store at its default format; the test proves nothing")
	}

	changed, err := Upgrade(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("Upgrade reported nothing to do on a v1 store")
	}
	if got := countV2(t, dir); got != 1000 {
		t.Fatalf("after the upgrade v2 reads %d keys, want 1000", got)
	}
}

func TestUpgradeLeavesWhatNeedsNothing(t *testing.T) {
	ctx := context.Background()

	missing := filepath.Join(t.TempDir(), "missing")
	if changed, err := Upgrade(ctx, missing); err != nil || changed {
		t.Fatalf("a missing directory: changed %v, err %v", changed, err)
	}

	empty := t.TempDir()
	if changed, err := Upgrade(ctx, empty); err != nil || changed {
		t.Fatalf("an empty directory: changed %v, err %v", changed, err)
	}

	dir := filepath.Join(t.TempDir(), "kv")
	writeV1(t, dir, 10)
	if _, err := Upgrade(ctx, dir); err != nil {
		t.Fatal(err)
	}
	if changed, err := Upgrade(ctx, dir); err != nil || changed {
		t.Fatalf("a second upgrade: changed %v, err %v", changed, err)
	}

	modern := filepath.Join(t.TempDir(), "v2")
	db, err := v2.Open(modern, &v2.Options{FormatMajorVersion: v2.FormatNewest})
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	if changed, err := Upgrade(ctx, modern); err != nil || changed {
		t.Fatalf("a store v2 wrote: changed %v, err %v", changed, err)
	}
}

func TestUpgradeStopsOnACancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dir := filepath.Join(t.TempDir(), "kv")
	writeV1(t, dir, 10)
	if _, err := Upgrade(ctx, dir); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}
