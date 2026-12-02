// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

import (
	"encoding/binary"
	"errors"
	"testing"
	"time"
)

func commitMessage(commit, end uint64, at time.Time) []byte {
	out := binary.BigEndian.AppendUint64([]byte{msgCommit, 0}, commit)
	out = binary.BigEndian.AppendUint64(out, end)
	return binary.BigEndian.AppendUint64(out, uint64(at.Sub(postgresEpoch).Microseconds()))
}

// A Commit moves CommitEnd to its TransactionEndLSN, the one position a
// consumer may confirm; before the first it is 0, and nothing is a change.
func TestDecoderReportsTheCommitEnd(t *testing.T) {
	t.Parallel()
	d := decoderWithUsers(t)
	if d.CommitEnd() != 0 {
		t.Fatalf("CommitEnd before any commit = %v", d.CommitEnd())
	}
	at := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	if _, ok, err := d.Decode(commitMessage(0x100, 0x128, at)); ok || err != nil {
		t.Fatalf("Decode(Commit) = %v, %v", ok, err)
	}
	if d.CommitEnd() != 0x128 {
		t.Fatalf("CommitEnd = %v, want 0/128", d.CommitEnd())
	}
	if _, _, err := d.Decode(commitMessage(0x100, 0x128, at)[:10]); !errors.Is(err, ErrMalformed) {
		t.Fatalf("a short Commit = %v, want ErrMalformed", err)
	}
}

// A streamed transaction's Insert carries its xid before the relation id. The
// Decoder used to read the xid as the relation id and drop the change, so a
// stream started with Streaming lost every change of a large transaction
// without an error; two-phase messages went the same way.
func TestDecoderRefusesStreamedAndTwoPhaseMessages(t *testing.T) {
	t.Parallel()
	for _, kind := range []byte{msgStreamStart, msgStreamStop, msgStreamCommit, msgStreamAbort,
		msgBeginPrepare, msgPrepare, msgCommitPrepared, msgRollbackPrepared, msgStreamPrepare} {
		if _, ok, err := NewDecoder().Decode([]byte{kind, 0, 0, 0, 1}); ok || !errors.Is(err, ErrUnsupportedMessage) {
			t.Errorf("Decode(%q) = %v, %v, want ErrUnsupportedMessage", kind, ok, err)
		}
	}
}

// Under REPLICA IDENTITY DEFAULT the old row holds the key alone, and pgoutput
// sends every other column as NULL. Those reached the caller as old values of
// NULL, which a consumer could not tell from a column that really was NULL.
func TestKeyOnlyOldRowLeavesOtherColumnsOut(t *testing.T) {
	t.Parallel()
	d := decoderWithUsers(t)
	del, _, err := d.Decode(changeMessage(Delete, 7, []byte{tupleKey}, tuple(textColumn("1"), nullColumn, nullColumn)))
	if err != nil || del.Before["id"] != "1" || len(del.Before) != 1 {
		t.Fatalf("Before = %v, %v; want only the key", del.Before, err)
	}
	if !d.relations[7].Key[0] || d.relations[7].Key[1] {
		t.Fatalf("Key = %v, want only the first column", d.relations[7].Key)
	}
}

// A Truncate's relation count was checked against what followed only when the
// option byte had been read, so five bytes claiming four billion relations
// allocated 16 GiB and killed the process.
func TestShortTruncateDoesNotAllocateItsCount(t *testing.T) {
	t.Parallel()
	for _, streamed := range []bool{false, true} {
		msg := []byte("T\xff\xff\xff\xff")
		if streamed {
			msg = []byte("T\x00\x00\x00\x01\xff\xff\xff\xff")
		}
		if _, err := ParseMessage(msg, streamed); !errors.Is(err, ErrMalformed) {
			t.Fatalf("ParseMessage(%q) = %v, want ErrMalformed", msg, err)
		}
	}
}

// Every pgoutput message ParseMessage reads, in and out of a stream. FuzzDecode
// alone never reached the Truncate count that allocated 16 GiB.
func FuzzParseMessage(f *testing.F) {
	f.Add([]byte("T\x00\x00\x00\x01\x00\x00\x00\x00\x07"), false)
	f.Add(commitMessage(1, 2, time.Now()), false)
	f.Add(relationMessage(7, "public", "users", "id"), true)
	f.Fuzz(func(t *testing.T, record []byte, streamed bool) {
		_, _ = ParseMessage(record, streamed)
	})
}
