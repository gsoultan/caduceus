// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cockroach

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/gsoultan/caduceus"
	"github.com/gsoultan/caduceus/cdc"
)

// TestLiveChangefeedFamilies watches a table of three column families, and
// one of one family that has rows the feed must not scan.
func TestLiveChangefeedFamilies(t *testing.T) {
	url := os.Getenv("COCKROACH_URL")
	if url == "" {
		t.Skip("COCKROACH_URL is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	conn, err := Connect(ctx, url, caduceus.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	for _, q := range []string{
		"SET CLUSTER SETTING kv.rangefeed.enabled = true",
		"DROP TABLE IF EXISTS cf_fam",
		"CREATE TABLE cf_fam (id INT8 PRIMARY KEY, a STRING, b STRING, c INT8, FAMILY f0 (id, a), FAMILY f1 (b), FAMILY f2 (c))",
		"INSERT INTO cf_fam VALUES (0, 'before the feed', 'x', 0)",
	} {
		if _, err := conn.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	src, err := NewChangefeedSource(ctx, url, ChangefeedOptions{Tables: []string{"cf_fam"}, Resolved: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close(ctx)
	for _, q := range []string{
		"INSERT INTO cf_fam VALUES (1, 'a1', 'b1', 1)",
		"UPDATE cf_fam SET b = 'b2' WHERE id = 1",
		"UPDATE cf_fam SET b = NULL, c = NULL WHERE id = 1",
		"DELETE FROM cf_fam WHERE id = 1",
	} {
		if _, err := conn.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	next := func() cdc.Change {
		t.Helper()
		c, err := src.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if c.Table.Table != "cf_fam" || c.Key["id"] != json.Number("1") {
			t.Fatalf("change of %+v, key %v: the row before the feed, or a family as a table", c.Table, c.Key)
		}
		return c
	}
	ins := next()
	if ins.Op != cdc.Insert || ins.After["a"] != "a1" || ins.After["b"] != "b1" || ins.After["c"] != json.Number("1") {
		t.Errorf("insert: %+v", ins)
	}
	up := next()
	if up.Op != cdc.Update || up.After["b"] != "b2" || up.Before["b"] != "b1" {
		t.Errorf("update of one family: %+v", up)
	}
	nulled := next()
	if nulled.Op != cdc.Update || nulled.After == nil {
		t.Errorf("update to NULL of two families: %+v", nulled)
	}
	if v, ok := nulled.After["b"]; ok && v != nil {
		t.Errorf("update to NULL: b = %v", v)
	}
	del := next()
	if del.Op != cdc.Delete || del.Before["a"] != "a1" {
		t.Errorf("delete: %+v", del)
	}
}
