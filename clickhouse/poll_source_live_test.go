// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// TestLivePollSource reads a ReplacingMergeTree's new rows: inserts,
// replacements and deletes, then resumes.
func TestLivePollSource(t *testing.T) {
	url := os.Getenv("CLICKHOUSE_URL")
	c := connect(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	exec(t, c, "DROP TABLE IF EXISTS caduceus_poll")
	exec(t, c, `CREATE TABLE caduceus_poll (
		id UInt64, name String, version UInt64, is_deleted UInt8 DEFAULT 0,
		at DateTime64(6) DEFAULT now64(6)
	) ENGINE = ReplacingMergeTree(version, is_deleted) ORDER BY id`)
	exec(t, c, "INSERT INTO caduceus_poll (id, name, version) VALUES (1, 'before the source', 1)")

	opts := PollOptions{
		Table: "default.caduceus_poll", Cursor: []string{"version", "id"}, Key: []string{"id"},
		Columns: []string{"id", "name", "is_deleted"}, Replacing: true, Deleted: "is_deleted",
		Interval: 50 * time.Millisecond, Batch: 2,
	}
	src, err := NewPollSource(ctx, url, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close(ctx)
	exec(t, c, "INSERT INTO caduceus_poll (id, name, version) VALUES (2, 'two', 2), (3, 'three', 2), (4, 'four', 2)")
	exec(t, c, "INSERT INTO caduceus_poll (id, name, version) VALUES (2, 'two again', 3)")
	exec(t, c, "INSERT INTO caduceus_poll (id, name, version, is_deleted) VALUES (3, '', 4, 1)")

	var got []cdc.Change
	for range 5 {
		ch, err := src.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ch)
	}
	want := []struct {
		op   cdc.Op
		id   uint64
		name string
	}{{cdc.Replace, 2, "two"}, {cdc.Replace, 3, "three"}, {cdc.Replace, 4, "four"}, {cdc.Replace, 2, "two again"}, {cdc.Delete, 3, ""}}
	for i, w := range want {
		ch := got[i]
		row := ch.After
		if ch.Op == cdc.Delete {
			row = ch.Before
		}
		if ch.Op != w.op || ch.Key["id"] != w.id || row["name"] != w.name || ch.Table != (cdc.Table{Database: "default", Table: "caduceus_poll"}) || ch.Position == "" {
			t.Errorf("change %d: %+v, want %+v", i, ch, w)
		}
	}

	// Resumed after the third change, a new source reads the last two.
	again, err := NewPollSource(ctx, url, PollOptions{Table: opts.Table, Cursor: opts.Cursor, Resume: got[2].Position, Interval: opts.Interval})
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close(ctx)
	for _, w := range got[3:] {
		ch, err := again.Next(ctx)
		if err != nil || ch.Op != cdc.Insert || ch.After["id"] != w.Key["id"] {
			t.Fatalf("resumed: %+v %v", ch, err)
		}
	}

	// With InitialScan the rows already there come first; a Next whose
	// context ends leaves the source usable.
	scan, err := NewPollSource(ctx, url, PollOptions{Table: "caduceus_poll", Cursor: []string{"at", "id"}, InitialScan: true, Lag: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer scan.Close(ctx)
	if ch, err := scan.Next(ctx); err != nil || ch.After["id"] != uint64(1) {
		t.Fatalf("initial scan: %+v %v", ch, err)
	}
	for range 5 {
		if _, err := scan.Next(ctx); err != nil {
			t.Fatal(err)
		}
	}
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	if _, err := scan.Next(short); err == nil {
		t.Fatal("a change out of nowhere")
	}
	exec(t, c, "INSERT INTO caduceus_poll (id, name, version) VALUES (9, 'nine', 9)")
	if ch, err := scan.Next(ctx); err != nil || ch.After["name"] != "nine" {
		t.Fatalf("after a cancelled Next: %+v %v", ch, err)
	}
}
