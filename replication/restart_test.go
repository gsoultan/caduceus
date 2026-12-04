// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/wire"
)

// Confirming CommitEnd after a transaction is handled loses nothing on a
// restart, however transactions interleave.
//
// WALRecord used to offer End, Start plus the length of the decoded message,
// as the position to confirm. It is not a WAL position: confirming it past the
// first of two interleaved transactions, or past a change with a large value,
// made the server skip transactions on the next start that had never been
// delivered. Here the second transaction starts first and commits last, so its
// insert sits before the first one's commit in the WAL.
func TestLiveRestartAfterConfirmingCommitEndLosesNothing(t *testing.T) {
	first, second := liveConn(t, ""), liveConn(t, "")
	ctx := t.Context()
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	table, publication, slot := "caduceus_restart_"+suffix, "caduceus_pub_"+suffix, "caduceus_slot_"+suffix
	if _, err := first.Exec(ctx, "CREATE TABLE "+table+" (id int PRIMARY KEY, note text); CREATE PUBLICATION "+publication+" FOR TABLE "+table); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = first.Exec(context.Background(), "SELECT pg_drop_replication_slot('"+slot+"'); DROP PUBLICATION IF EXISTS "+publication+"; DROP TABLE IF EXISTS "+table)
	})
	walsender := liveConn(t, "database")
	if _, err := CreateReplicationSlot(ctx, walsender, slot, "pgoutput", SlotOptions{Snapshot: "noexport"}); err != nil {
		t.Fatal(err)
	}
	_ = walsender.Close(ctx)

	// The late transaction writes first and commits last; between them, one
	// with a value far larger than any WAL distance it could be mistaken for.
	if _, err := second.Exec(ctx, "BEGIN; INSERT INTO "+table+" VALUES (2, 'late')"); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Exec(ctx, "INSERT INTO "+table+" VALUES (1, repeat('x', 200000))"); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Exec(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}

	if ids := readTransactions(t, slot, publication, 1); len(ids) != 1 || ids[0] != "1" {
		t.Fatalf("first transaction delivered %v, want [1]", ids)
	}
	// Restart from the slot alone: everything not confirmed must come again.
	ids := readTransactions(t, slot, publication, 1)
	if len(ids) != 1 || ids[0] != "2" {
		t.Fatalf("after a restart the stream delivered %v, want [2]: a transaction was skipped", ids)
	}
}

// readTransactions starts the slot from its confirmed position, collects the
// inserted ids of the next n transactions that touch the table, and confirms
// the CommitEnd of the last of them before it stops, as a consumer does once
// it has handled them.
func readTransactions(t *testing.T, slot, publication string, n int) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	args := PgoutputOptions{ProtoVersion: 1, Publications: []string{publication}}.Args()
	// The walsender of the read before ends after its client has gone, and
	// holds the slot until it does: 55006, the slot is active, until then.
	var walsender *wire.Conn
	for {
		walsender = liveConn(t, "database")
		err := StartReplication(ctx, walsender, slot, 0, StartOptions{PluginArgs: args})
		if err == nil {
			break
		}
		_ = walsender.Close(context.Background())
		var pgErr *wire.Error
		if !errors.As(err, &pgErr) || pgErr.Code != "55006" || ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	defer walsender.Close(context.Background())
	decoder := NewDecoder()
	var ids []string
	for done := 0; done < n; {
		if ctx.Err() != nil {
			t.Fatalf("ids so far %v", ids)
		}
		_ = walsender.NetConn().SetReadDeadline(time.Now().Add(5 * time.Second))
		kind, body, err := walsender.Receive()
		if err != nil {
			t.Fatal(err)
		}
		if kind != wire.MsgCopyData || len(body) == 0 || body[0] != XLogData {
			continue
		}
		record, err := ParseXLogData(body)
		if err != nil {
			t.Fatal(err)
		}
		before := decoder.CommitEnd()
		change, ok, err := decoder.Decode(record.Data)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			ids = append(ids, change.After["id"].(string))
		}
		if decoder.CommitEnd() != before && len(ids) > 0 {
			done++
			if record.Start != decoder.CommitEnd() {
				t.Errorf("a Commit's record starts at %v, its TransactionEndLSN is %v", record.Start, decoder.CommitEnd())
			}
		}
	}
	end := decoder.CommitEnd()
	if err := SendStandbyStatusUpdate(ctx, walsender, StandbyStatusUpdate{WALWritePosition: end, WALFlushPosition: end, WALApplyPosition: end, ReplyRequested: true}); err != nil {
		t.Fatal(err)
	}
	// The reply to it is proof the server has read the confirmation.
	for {
		_ = walsender.NetConn().SetReadDeadline(time.Now().Add(5 * time.Second))
		kind, body, err := walsender.Receive()
		if err != nil {
			t.Fatal(err)
		}
		if kind == wire.MsgCopyData && len(body) > 0 && body[0] == PrimaryKeepalive {
			return ids
		}
	}
}
