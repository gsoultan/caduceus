// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/cdc"
	"github.com/gsoultan/caduceus/wire"
)

// Source reads row changes with typed values, gives each transaction's last
// change its commit's Position, and a new Source resumed from an acked
// Position replays only what came after it.
func TestLiveSource(t *testing.T) {
	sql := liveConn(t, "")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	table, publication, slot := "caduceus_src_"+suffix, "caduceus_srcpub_"+suffix, "caduceus_srcslot_"+suffix
	if _, err := sql.Exec(ctx, "CREATE TABLE "+table+" (id int PRIMARY KEY, note text, at timestamptz); CREATE PUBLICATION "+publication+" FOR TABLE "+table); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = sql.Exec(context.Background(), "SELECT pg_drop_replication_slot('"+slot+"') FROM pg_replication_slots WHERE slot_name = '"+slot+"'; DROP PUBLICATION IF EXISTS "+publication+"; DROP TABLE IF EXISTS "+table)
	})
	open := func(resume cdc.Position) *Source {
		// The walsender of a closed Source ends after its client has gone,
		// and holds the slot until it does: 55006, the slot is active.
		for {
			conn, err := wire.Connect(ctx, liveConfig(t, "database"))
			if err != nil {
				t.Fatal(err)
			}
			src, err := NewSource(ctx, conn, SourceOptions{Slot: slot, CreateSlot: true, Publications: []string{publication}, Resume: resume, StatusInterval: 200 * time.Millisecond})
			if err == nil {
				return src
			}
			_ = conn.Close(context.Background())
			var pgErr *wire.Error
			if !errors.As(err, &pgErr) || pgErr.Code != "55006" || ctx.Err() != nil {
				t.Fatal(err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	src := open("")
	// One query string runs as one transaction, so each is its own call.
	for _, q := range []string{"INSERT INTO " + table + " VALUES (1, 'a', now()), (2, 'b', now())", "UPDATE " + table + " SET note = 'c' WHERE id = 1", "DELETE FROM " + table + " WHERE id = 2", "TRUNCATE " + table} {
		if _, err := sql.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	want := []struct {
		op       cdc.Op
		position bool
	}{{cdc.Insert, false}, {cdc.Insert, true}, {cdc.Update, true}, {cdc.Delete, true}, {cdc.Truncate, true}}
	var changes []cdc.Change
	for i, w := range want {
		ch, err := src.Next(ctx)
		if err != nil {
			t.Fatalf("change %d: %v", i, err)
		}
		if ch.Op != w.op || (ch.Position != "") != w.position || ch.Table.Table != table {
			t.Fatalf("change %d = %+v", i, ch)
		}
		changes = append(changes, ch)
	}
	if id, _ := changes[0].After["id"].(int32); id != 1 || changes[0].Key["id"] != int32(1) {
		t.Errorf("insert after %#v key %#v", changes[0].After, changes[0].Key)
	}
	if _, ok := changes[0].After["at"].(time.Time); !ok {
		t.Errorf("timestamptz decoded as %T", changes[0].After["at"])
	}
	if changes[2].After["note"] != "c" || changes[3].Key["id"] != int32(2) {
		t.Errorf("update %#v delete key %#v", changes[2].After, changes[3].Key)
	}
	// Ack the first transaction, then restart: the rest comes again.
	if err := src.Ack(ctx, changes[1].Position); err != nil {
		t.Fatal(err)
	}
	if err := src.Close(ctx); err != nil {
		t.Fatal(err)
	}
	again := open("")
	defer again.Close(ctx)
	ch, err := again.Next(ctx)
	if err != nil || ch.Op != cdc.Update || ch.Position != changes[2].Position {
		t.Fatalf("after restart: %+v %v", ch, err)
	}
}
