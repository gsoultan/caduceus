// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cockroach

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/gsoultan/caduceus"
	"github.com/gsoultan/caduceus/cdc"
)

// TestLiveChangefeed needs COCKROACH_URL, a CockroachDB with
// kv.rangefeed.enabled.
func TestLiveChangefeed(t *testing.T) {
	url := os.Getenv("COCKROACH_URL")
	if url == "" {
		t.Skip("COCKROACH_URL is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	conn, err := caduceus.Connect(ctx, url, caduceus.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	for _, q := range []string{
		"SET CLUSTER SETTING kv.rangefeed.enabled = true",
		"DROP TABLE IF EXISTS cf_items",
		"CREATE TABLE cf_items (id INT8, k STRING, v DECIMAL, note STRING, PRIMARY KEY (id, k))",
		"INSERT INTO cf_items VALUES (1, 'a', 1.5, 'old')",
	} {
		if _, err := conn.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	src, err := NewChangefeedSource(ctx, url, ChangefeedOptions{Tables: []string{"cf_items"}, InitialScan: true, Resolved: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close(ctx)
	next := func() cdc.Change {
		t.Helper()
		c, err := src.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	key := map[string]any{"id": json.Number("1"), "k": "a"}
	if c := next(); c.Op != cdc.Insert || !reflect.DeepEqual(c.Key, key) || c.After["note"] != "old" || c.Table.Table != "cf_items" || c.Table.Schema != "public" {
		t.Fatalf("initial scan: %+v", c)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"UPDATE cf_items SET v = 12345678901234567890.123, note = NULL WHERE id = 1",
		"INSERT INTO cf_items VALUES (2, 'b', 2, 'two')",
	} {
		if _, err := tx.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "DELETE FROM cf_items WHERE id = 2"); err != nil {
		t.Fatal(err)
	}
	up, ins := next(), next()
	if up.Op == cdc.Insert {
		up, ins = ins, up
	}
	if up.Op != cdc.Update || up.After["v"] != json.Number("12345678901234567890.123") || up.After["note"] != nil || up.Before["note"] != "old" {
		t.Errorf("update: %+v", up)
	}
	if ins.Op != cdc.Insert || ins.After["note"] != "two" || ins.TxID != up.TxID {
		t.Errorf("insert: %+v (tx %s, %s)", ins, ins.TxID, up.TxID)
	}
	del := next()
	if del.Op != cdc.Delete || !reflect.DeepEqual(del.Key, map[string]any{"id": json.Number("2"), "k": "b"}) || del.Before["note"] != "two" || del.Position == "" {
		t.Errorf("delete: %+v", del)
	}
	if del.Committed.Before(up.Committed) || time.Since(del.Committed) > time.Minute {
		t.Errorf("commit times %v %v", up.Committed, del.Committed)
	}

	// Resumed after the transaction, a new source reads only the delete.
	pos := ins.Position
	if pos == "" {
		pos = up.Position
	}
	if pos == "" {
		t.Fatal("the transaction's last change has no position")
	}
	again, err := NewChangefeedSource(ctx, url, ChangefeedOptions{Tables: []string{"public.cf_items"}, Resume: pos, Resolved: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close(ctx)
	c, err := again.Next(ctx)
	if err != nil || c.Op != cdc.Delete || c.TxID != del.TxID {
		t.Fatalf("resumed: %+v %v", c, err)
	}

	// A Next whose context ends leaves the source usable.
	short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	if _, err := again.Next(short); err == nil {
		t.Fatal("a change out of nowhere")
	}
	stop()
	if _, err := conn.Exec(ctx, "INSERT INTO cf_items VALUES (3, 'c', 3, 'three')"); err != nil {
		t.Fatal(err)
	}
	if c, err := again.Next(ctx); err != nil || c.Op != cdc.Insert || c.After["note"] != "three" {
		t.Fatalf("after a cancelled Next: %+v %v", c, err)
	}
}
