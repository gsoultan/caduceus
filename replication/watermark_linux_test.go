// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

//go:build linux

package replication

import (
	"context"
	"net"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/wire"
)

// lowWater reads the socket's receive low-water mark, or skips the test where
// the connection is not TCP.
func lowWater(t *testing.T, conn *wire.Conn) int {
	t.Helper()
	tcp, ok := conn.NetConn().(*net.TCPConn)
	if !ok {
		t.Skip("not a TCP connection")
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	mark := 0
	if err := raw.Control(func(fd uintptr) {
		mark, err = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVLOWAT)
	}); err != nil {
		t.Fatal(err)
	}
	return mark
}

// A slot with a backlog streams it as fast as the walsender decodes it, one
// small CopyData at a time, and a reader that keeps up used to be woken for
// every one: some 860,000 reads for a million changes, which cost the client
// four times the CPU and slowed the walsender, which has to wake it each time,
// to less than half the rate pgx and pglogrepl drained the same backlog at.
// The stream now has the socket's low-water mark raised under it while it runs
// fast, and lowered within milliseconds of a pause, so a change made after the
// backlog still arrives at once.
func TestLiveBacklogRaisesTheMarkAndAPauseDelivers(t *testing.T) {
	sql := liveConn(t, "")
	walsender := liveConn(t, "database")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	table, publication, slot := "caduceus_mark_"+suffix, "caduceus_markpub_"+suffix, "caduceus_markslot_"+suffix
	if _, err := sql.Exec(ctx, "CREATE TABLE "+table+" (id int PRIMARY KEY, note text); CREATE PUBLICATION "+publication+" FOR TABLE "+table); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = sql.Exec(context.Background(), "DROP PUBLICATION IF EXISTS "+publication+"; DROP TABLE IF EXISTS "+table)
	})
	if _, err := CreateReplicationSlot(ctx, walsender, slot, "pgoutput", SlotOptions{Temporary: true, Snapshot: "noexport"}); err != nil {
		t.Fatal(err)
	}
	// About 40 MB of pgoutput, in transactions of 1,000 rows.
	const backlog = 300000
	for i := 0; i < backlog; i += 1000 {
		if _, err := sql.Exec(ctx, "INSERT INTO "+table+" SELECT g, repeat('x', 100) FROM generate_series("+strconv.Itoa(i+1)+", "+strconv.Itoa(i+1000)+") g"); err != nil {
			t.Fatal(err)
		}
	}
	args := PgoutputOptions{ProtoVersion: 1, Publications: []string{publication}}.Args()
	if err := StartReplication(ctx, walsender, slot, 0, StartOptions{PluginArgs: args}); err != nil {
		t.Fatal(err)
	}

	inserts, raised := 0, false
	next := func() Message {
		t.Helper()
		for {
			_ = walsender.NetConn().SetReadDeadline(time.Now().Add(10 * time.Second))
			kind, body, err := walsender.Receive()
			if err != nil {
				t.Fatalf("after %d inserts: %v", inserts, err)
			}
			if kind != wire.MsgCopyData || len(body) == 0 || body[0] == PrimaryKeepalive {
				continue
			}
			record, err := ParseXLogData(body)
			if err != nil {
				t.Fatal(err)
			}
			parsed, err := ParseMessage(record.Data, false)
			if err != nil {
				t.Fatal(err)
			}
			return parsed
		}
	}
	for inserts < backlog {
		if _, ok := next().(*InsertMessage); !ok {
			continue
		}
		inserts++
		if inserts%1000 == 0 && lowWater(t, walsender) > 1 {
			raised = true
		}
	}
	if !raised {
		t.Fatal("the low-water mark was never seen raised under a backlog of 300,000 changes")
	}

	// The stream is quiet now: the mark must have come down, and a change
	// made now must arrive as soon as the walsender sends it, not wait for
	// 64 KiB that are not coming.
	time.Sleep(100 * time.Millisecond)
	if mark := lowWater(t, walsender); mark != 1 {
		t.Fatalf("low-water mark after the backlog = %d, want 1", mark)
	}
	start := time.Now()
	if _, err := sql.Exec(ctx, "INSERT INTO "+table+" VALUES (0, 'live')"); err != nil {
		t.Fatal(err)
	}
	for {
		if insert, ok := next().(*InsertMessage); ok {
			if got := string(insert.Tuple.Columns[1].Data); got != "live" {
				t.Fatalf("the change after the backlog has note %q, want live", got)
			}
			break
		}
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("a change made after the backlog took %v to arrive", took)
	}
}
