// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// The source reads inserts, updates, row, partition and range deletions with
// pre- and post-images, in time order, and resumes after a Position.
func TestLiveScyllaCDC(t *testing.T) {
	s := liveSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if err := s.Exec(ctx, "SELECT time FROM system_distributed.cdc_generation_timestamps LIMIT 1", WithConsistency(One)); err != nil {
		t.Skip("not ScyllaDB: ", err)
	}
	for _, q := range []string{
		"CREATE KEYSPACE IF NOT EXISTS caduceus_cdc WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': false}",
		"DROP TABLE IF EXISTS caduceus_cdc.items",
		"CREATE TABLE caduceus_cdc.items (p int, c int, v text, n int, PRIMARY KEY (p, c)) WITH cdc = {'enabled': true, 'preimage': true, 'postimage': true}",
	} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	src, err := s.NewScyllaCDCSource(ctx, ScyllaCDCOptions{Tables: []string{"caduceus_cdc.items"}, ConfidenceWindow: time.Second, PollInterval: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close(ctx)
	for _, q := range []string{
		"INSERT INTO caduceus_cdc.items (p, c, v, n) VALUES (1, 1, 'a', 10)",
		"UPDATE caduceus_cdc.items SET v = 'b', n = null WHERE p = 1 AND c = 1",
		"DELETE FROM caduceus_cdc.items WHERE p = 1 AND c = 1",
		"DELETE FROM caduceus_cdc.items WHERE p = 1 AND c > 3 AND c <= 5",
		"DELETE FROM caduceus_cdc.items WHERE p = 2",
	} {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var got []cdc.Change
	for range 5 {
		ch, err := src.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ch.Position == "" || ch.Table != (cdc.Table{Database: "caduceus_cdc", Table: "items"}) {
			t.Fatalf("%+v", ch)
		}
		got = append(got, ch)
	}
	ins, upd, del, rng, part := got[0], got[1], got[2], got[3], got[4]
	if ins.Op != cdc.Insert || !reflect.DeepEqual(ins.After, map[string]any{"p": int32(1), "c": int32(1), "v": "a", "n": int32(10)}) || !reflect.DeepEqual(ins.Key, map[string]any{"p": int32(1), "c": int32(1)}) {
		t.Errorf("insert %+v", ins)
	}
	if upd.Op != cdc.Update || upd.Before["v"] != "a" || upd.After["v"] != "b" || upd.After["n"] != nil {
		t.Errorf("update %+v", upd)
	}
	if del.Op != cdc.Delete || del.Before["v"] != "b" || del.Key["c"] != int32(1) {
		t.Errorf("delete %+v", del)
	}
	if rng.Op != cdc.Delete || rng.Statement != `"c" > 3 AND "c" <= 5` || rng.Key["p"] != int32(1) {
		t.Errorf("range delete %+v", rng)
	}
	if part.Op != cdc.Delete || !reflect.DeepEqual(part.Key, map[string]any{"p": int32(2)}) {
		t.Errorf("partition delete %+v", part)
	}
	// Resumed after the update, a new source reads the rest.
	again, err := s.NewScyllaCDCSource(ctx, ScyllaCDCOptions{Tables: []string{"caduceus_cdc.items"}, Resume: upd.Position, ConfidenceWindow: time.Second, PollInterval: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := again.Next(ctx)
	if err != nil || ch.Position != del.Position {
		t.Fatalf("resumed: %+v %v", ch, err)
	}
	_ = again.Close(ctx)
	if _, err := again.Next(ctx); err != cdc.ErrClosed {
		t.Fatalf("after Close: %v", err)
	}
}
