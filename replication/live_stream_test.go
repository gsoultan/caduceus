// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/codec"
	"github.com/gsoultan/caduceus/wire"
)

// A transaction larger than logical_decoding_work_mem, streamed while it runs
// with values in binary: DecodeEvent follows its chunks, a rolled-back
// savepoint's changes are aborted, or never sent, and what the StreamCommit
// confirms is exactly the rows that committed, their ids decoding by type.
func TestLiveDecodeEventStreamsALargeTransaction(t *testing.T) {
	sql := liveConn(t, "")
	config := liveConfig(t, "database")
	config.RuntimeParams["logical_decoding_work_mem"] = "64kB"
	walsender, err := wire.Connect(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = walsender.Close(context.Background()) })
	ctx := t.Context()
	if serverMajor(t, sql) < 14 {
		t.Skip("streaming needs PostgreSQL 14")
	}
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	table, publication, slot := "caduceus_stream_"+suffix, "caduceus_spub_"+suffix, "caduceus_sslot_"+suffix
	if _, err := sql.Exec(ctx, "CREATE TABLE "+table+" (id int PRIMARY KEY, note text); CREATE PUBLICATION "+publication+" FOR TABLE "+table); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = sql.Exec(context.Background(), "DROP PUBLICATION IF EXISTS "+publication+"; DROP TABLE IF EXISTS "+table)
	})
	if _, err := CreateReplicationSlot(ctx, walsender, slot, "pgoutput", SlotOptions{Temporary: true, Snapshot: "noexport"}); err != nil {
		t.Fatal(err)
	}
	const kept, rolledBack = 3000, 2000
	if _, err := sql.Exec(ctx, "BEGIN; INSERT INTO "+table+" SELECT g, repeat('x', 200) FROM generate_series(1, "+strconv.Itoa(kept)+") g; "+
		"SAVEPOINT s; INSERT INTO "+table+" SELECT g, repeat('y', 200) FROM generate_series(100001, "+strconv.Itoa(100000+rolledBack)+") g; ROLLBACK TO SAVEPOINT s; COMMIT"); err != nil {
		t.Fatal(err)
	}
	args := PgoutputOptions{ProtoVersion: 2, Publications: []string{publication}, Binary: true, Streaming: "on"}.Args()
	if err := StartReplication(ctx, walsender, slot, 0, StartOptions{PluginArgs: args}); err != nil {
		t.Fatal(err)
	}

	d := NewDecoder()
	pending := map[uint32]map[uint32]int{} // streamed xid -> subxid -> changes
	chunks, committed, sum := 0, 0, int64(0)
	for committed == 0 {
		_ = walsender.NetConn().SetReadDeadline(time.Now().Add(10 * time.Second))
		kind, body, err := walsender.Receive()
		if err != nil {
			t.Fatal(err)
		}
		if kind != wire.MsgCopyData || len(body) == 0 || body[0] == PrimaryKeepalive {
			continue
		}
		record, err := ParseXLogData(body)
		if err != nil {
			t.Fatal(err)
		}
		event, err := d.DecodeEvent(record.Data)
		if err != nil {
			t.Fatalf("DecodeEvent(%q) = %v", record.Data[0], err)
		}
		switch event.Kind {
		case EventStreamStart:
			chunks++
		case EventChange:
			if !event.Streamed {
				t.Fatalf("a change of the large transaction was not streamed: %+v", event)
			}
			if event.After[0].Kind != TupleBinary {
				t.Fatalf("id came as %q, want binary", event.After[0].Kind)
			}
			id, err := codec.Natural(event.Relation.Types[0], 1, event.After[0].Data)
			if err != nil {
				t.Fatal(err)
			}
			if subs := pending[event.Transaction.XID]; subs == nil {
				pending[event.Transaction.XID] = map[uint32]int{}
			}
			pending[event.Transaction.XID][event.SubXID]++
			if event.SubXID == event.Transaction.XID {
				sum += int64(id.(int32))
			}
		case EventStreamAbort:
			delete(pending[event.Transaction.XID], event.SubXID)
		case EventStreamCommit:
			for _, n := range pending[event.Transaction.XID] {
				committed += n
			}
			if event.CommitEnd == 0 || d.CommitEnd() != event.CommitEnd {
				t.Fatalf("StreamCommit CommitEnd = %v, decoder %v", event.CommitEnd, d.CommitEnd())
			}
		}
	}
	if chunks < 2 {
		t.Errorf("the transaction came in %d chunks; logical_decoding_work_mem of 64kB should have split it", chunks)
	}
	if committed != kept || sum != kept*(kept+1)/2 {
		t.Errorf("committed %d changes, ids summing to %d; want %d summing to %d", committed, sum, kept, kept*(kept+1)/2)
	}
}
