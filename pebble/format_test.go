// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// A store written by Pebble v1 at its default format has no format marker,
// only a CURRENT file, and one ratcheted part of the way has a marker below
// what Pebble v2 reads. Pebble refuses both with an error that only its text
// tells apart from any other, so a program could not tell "upgrade this
// store" from "this store is broken". NewDB must say which it is.
func TestNewDBRefusesAnOldFormatWithErrFormatTooOld(t *testing.T) {
	for name, files := range map[string][]string{
		"v1 default format, no marker":    {"CURRENT", "MANIFEST-000001", "OPTIONS-000003"},
		"v1 ratcheted below v2's minimum": {"CURRENT", "MANIFEST-000001", "marker.format-version.000002.012"},
		"the newest marker decides":       {"CURRENT", "marker.format-version.000001.016", "marker.format-version.000002.005"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			for _, f := range files {
				if err := os.WriteFile(filepath.Join(dir, f), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			db, err := NewDB(context.Background(), &Config{Dir: dir})
			if err == nil {
				db.Close()
				t.Fatal("opened a store in a format Pebble v2 cannot read")
			}
			if !errors.Is(err, ErrFormatTooOld) {
				t.Fatalf("got %v, want ErrFormatTooOld", err)
			}
		})
	}
}

func TestStoreFormat(t *testing.T) {
	tests := []struct {
		files []string
		want  int
	}{
		{nil, 0},
		{[]string{"unrelated.txt"}, 0},
		{[]string{"CURRENT"}, 1},
		{[]string{"CURRENT", "marker.format-version.000004.016"}, 16},
		{[]string{"marker.format-version.000004.024", "marker.manifest.000001.MANIFEST-000001"}, 24},
		{[]string{"marker.format-version.000009.013", "marker.format-version.000010.020"}, 20},
	}
	for _, tt := range tests {
		dir := t.TempDir()
		for _, f := range tt.files {
			if err := os.WriteFile(filepath.Join(dir, f), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if got := storeFormat(dir); got != tt.want {
			t.Errorf("%v: got %d, want %d", tt.files, got, tt.want)
		}
	}
	if got := storeFormat(filepath.Join(t.TempDir(), "missing")); got != 0 {
		t.Errorf("a missing directory: got %d, want 0", got)
	}
}

// A store this driver writes must still open after the check: it carries a
// marker at or above the minimum.
func TestNewDBReopensItsOwnStore(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "kv")
	db, err := NewDB(ctx, &Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set(ctx, []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = NewDB(ctx, &Config{Dir: dir})
	if err != nil {
		t.Fatalf("reopening: %v", err)
	}
	defer db.Close()
	if v, err := db.Get(ctx, []byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("got %q, %v", v, err)
	}
}

// L0CompactionThreshold reaches Pebble, from the Config and from the
// connection string: a program that bounds its disk and memory by compacting
// level 0 early needs it without reaching for Options.
func TestL0CompactionThreshold(t *testing.T) {
	c, err := ParseConfig("pebble:///kv?l0_compaction_threshold=2")
	if err != nil {
		t.Fatal(err)
	}
	if c.L0CompactionThreshold != 2 {
		t.Fatalf("parsed %d, want 2", c.L0CompactionThreshold)
	}
	c.Dir, c.InMemory = "", true
	o, closer, err := c.options()
	if err != nil {
		t.Fatal(err)
	}
	if closer != nil {
		closer.Close()
	}
	if o.L0CompactionThreshold != 2 {
		t.Fatalf("Pebble got %d, want 2", o.L0CompactionThreshold)
	}
	for _, bad := range []string{"-1", "x", "99999999999"} {
		if _, err := ParseConfig("pebble:///kv?l0_compaction_threshold=" + bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%s: got %v, want ErrInvalidConnString", bad, err)
		}
	}
}
