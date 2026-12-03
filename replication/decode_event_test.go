// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

import (
	"encoding/binary"
	"errors"
	"testing"
	"time"
)

func streamStart(xid uint32, first bool) []byte {
	out := binary.BigEndian.AppendUint32([]byte{msgStreamStart}, xid)
	if first {
		return append(out, 1)
	}
	return append(out, 0)
}

func streamCommit(xid uint32, end uint64) []byte {
	out := binary.BigEndian.AppendUint32([]byte{msgStreamCommit}, xid)
	out = append(out, 0)
	out = binary.BigEndian.AppendUint64(out, end-8)
	out = binary.BigEndian.AppendUint64(out, end)
	return binary.BigEndian.AppendUint64(out, 0)
}

func streamAbort(xid, sub uint32, v4 bool) []byte {
	out := binary.BigEndian.AppendUint32([]byte{msgStreamAbort}, xid)
	out = binary.BigEndian.AppendUint32(out, sub)
	if v4 {
		out = binary.BigEndian.AppendUint64(out, 0x500)
		out = binary.BigEndian.AppendUint64(out, 0)
	}
	return out
}

// inStream prefixes a Relation or change with the xid a stream carries first.
func inStream(xid uint32, message []byte) []byte {
	out := append([]byte{message[0]}, binary.BigEndian.AppendUint32(nil, xid)...)
	return append(out, message[1:]...)
}

func decodeEvent(t *testing.T, d *Decoder, record []byte) Event {
	t.Helper()
	event, err := d.DecodeEvent(record)
	if err != nil {
		t.Fatalf("DecodeEvent(%q) = %v", record[0], err)
	}
	return event
}

func columnText(columns []TupleColumn, i int) string {
	if i >= len(columns) || columns[i].Kind != TupleText {
		return "<not text>"
	}
	return string(columns[i].Data)
}

// A transaction's events, as the map decoder sees them, but positional and
// aliasing the record.
func TestDecodeEventFollowsATransaction(t *testing.T) {
	t.Parallel()
	d := NewDecoder()
	if e := decodeEvent(t, d, relationMessage(7, "public", "users", "id", "email", "bio")); e.Kind != EventRelation || e.Relation.Name != "users" || e.Relation.Types[1] != 25 || e.Relation.TypeModifiers[1] != -1 {
		t.Fatalf("Relation = %+v", e)
	}
	if e := decodeEvent(t, d, beginMessage(0x200, time.Now(), 42)); e.Kind != EventBegin || e.Transaction.XID != 42 {
		t.Fatalf("Begin = %+v", e)
	}
	ins := decodeEvent(t, d, changeMessage(Insert, 7, []byte{tupleNew}, tuple(textColumn("1"), textColumn("a@b"), nullColumn)))
	if ins.Kind != EventChange || ins.Op != Insert || ins.Before != nil || len(ins.After) != 3 ||
		columnText(ins.After, 1) != "a@b" || ins.After[2].Kind != TupleNull || ins.Transaction.XID != 42 || ins.Streamed {
		t.Fatalf("Insert = %+v", ins)
	}
	upd := decodeEvent(t, d, changeMessage(Update, 7, []byte{tupleOld}, tuple(textColumn("1"), textColumn("a@b"), nullColumn),
		[]byte{tupleNew}, tuple(textColumn("1"), textColumn("c@d"), unchangedColumn)))
	if upd.BeforeKind != TupleOld || columnText(upd.Before, 1) != "a@b" || columnText(upd.After, 1) != "c@d" || upd.After[2].Kind != TupleUnchanged {
		t.Fatalf("Update = %+v", upd)
	}
	plain := decodeEvent(t, d, changeMessage(Update, 7, []byte{tupleNew}, tuple(textColumn("1"), textColumn("e@f"), nullColumn)))
	if plain.BeforeKind != 0 || plain.Before != nil || columnText(plain.After, 1) != "e@f" {
		t.Fatalf("Update without old row = %+v", plain)
	}
	del := decodeEvent(t, d, changeMessage(Delete, 7, []byte{tupleKey}, tuple(textColumn("1"), nullColumn, nullColumn)))
	if del.Op != Delete || del.BeforeKind != TupleKey || columnText(del.Before, 0) != "1" || del.After != nil {
		t.Fatalf("Delete = %+v", del)
	}
	if e := decodeEvent(t, d, changeMessage(Insert, 99, []byte{tupleNew}, tuple(nullColumn))); e.Kind != EventSkipped {
		t.Fatalf("change to an unknown relation = %+v", e)
	}
	commit := decodeEvent(t, d, commitMessage(0x200, 0x228, time.Now()))
	if commit.Kind != EventCommit || commit.CommitEnd != 0x228 || d.CommitEnd() != 0x228 || commit.Transaction.XID != 42 {
		t.Fatalf("Commit = %+v", commit)
	}
}

// A large transaction streamed in chunks, interleaved with an ordinary one: the
// xid each streamed message carries first must not be read as a relation id,
// and the changes must say which transaction, and subtransaction, they are of.
func TestDecodeEventFollowsAStreamedTransaction(t *testing.T) {
	t.Parallel()
	d := NewDecoder()
	if e := decodeEvent(t, d, streamStart(900, true)); e.Kind != EventStreamStart || e.Transaction.XID != 900 {
		t.Fatalf("StreamStart = %+v", e)
	}
	if e := decodeEvent(t, d, inStream(900, relationMessage(7, "public", "users", "id", "email"))); e.Kind != EventRelation || !e.Streamed || e.Relation.ID != 7 {
		t.Fatalf("streamed Relation = %+v", e)
	}
	top := decodeEvent(t, d, inStream(900, changeMessage(Insert, 7, []byte{tupleNew}, tuple(textColumn("1"), textColumn("x")))))
	if top.Kind != EventChange || !top.Streamed || top.Transaction.XID != 900 || top.SubXID != 900 || columnText(top.After, 1) != "x" {
		t.Fatalf("streamed Insert = %+v", top)
	}
	sub := decodeEvent(t, d, inStream(901, changeMessage(Insert, 7, []byte{tupleNew}, tuple(textColumn("2"), textColumn("y")))))
	if sub.Transaction.XID != 900 || sub.SubXID != 901 {
		t.Fatalf("Insert in a subtransaction = %+v", sub)
	}
	if e := decodeEvent(t, d, []byte{msgStreamStop}); e.Kind != EventStreamStop || e.Transaction.XID != 900 {
		t.Fatalf("StreamStop = %+v", e)
	}

	// An ordinary transaction between the chunks reads as one.
	decodeEvent(t, d, beginMessage(0x300, time.Now(), 950))
	plain := decodeEvent(t, d, changeMessage(Insert, 7, []byte{tupleNew}, tuple(textColumn("3"), textColumn("z"))))
	if plain.Streamed || plain.Transaction.XID != 950 || columnText(plain.After, 0) != "3" {
		t.Fatalf("Insert between chunks = %+v", plain)
	}
	decodeEvent(t, d, commitMessage(0x300, 0x328, time.Now()))

	decodeEvent(t, d, streamStart(900, false))
	decodeEvent(t, d, []byte{msgStreamStop})
	for _, v4 := range []bool{false, true} {
		abort := decodeEvent(t, d, streamAbort(900, 901, v4))
		if abort.Kind != EventStreamAbort || abort.Transaction.XID != 900 || abort.SubXID != 901 {
			t.Fatalf("StreamAbort (v4 %v) = %+v", v4, abort)
		}
	}
	commit := decodeEvent(t, d, streamCommit(900, 0x428))
	if commit.Kind != EventStreamCommit || commit.Transaction.XID != 900 || commit.CommitEnd != 0x428 || d.CommitEnd() != 0x428 {
		t.Fatalf("StreamCommit = %+v", commit)
	}
}

// The fast path is worth having only if it allocates nothing once its buffers
// have grown.
func TestDecodeEventAllocatesNothing(t *testing.T) {
	d := NewDecoder()
	decodeEvent(t, d, relationMessage(7, "public", "users", "id", "email", "bio"))
	update := changeMessage(Update, 7, []byte{tupleOld}, tuple(textColumn("1"), textColumn("a@b"), nullColumn),
		[]byte{tupleNew}, tuple(textColumn("1"), textColumn("c@d"), unchangedColumn))
	streamed := inStream(900, update)
	start, stop := streamStart(900, true), []byte{msgStreamStop}
	allocs := testing.AllocsPerRun(1000, func() {
		if _, err := d.DecodeEvent(update); err != nil {
			t.Fatal(err)
		}
		_, _ = d.DecodeEvent(start)
		if _, err := d.DecodeEvent(streamed); err != nil {
			t.Fatal(err)
		}
		_, _ = d.DecodeEvent(stop)
	})
	if allocs != 0 {
		t.Fatalf("DecodeEvent allocated %v times per run", allocs)
	}
}

func TestDecodeEventMalformed(t *testing.T) {
	t.Parallel()
	d := decoderWithUsers(t)
	for name, record := range map[string][]byte{
		"empty":               nil,
		"short commit":        commitMessage(1, 2, time.Now())[:10],
		"short stream start":  []byte{msgStreamStart, 0, 0},
		"short stream commit": streamCommit(1, 0x100)[:12],
		"short stream abort":  []byte{msgStreamAbort, 0, 0, 0, 1},
		"delete without row":  changeMessage(Delete, 7, []byte{tupleNew}, tuple(nullColumn)),
		"bad column kind":     changeMessage(Insert, 7, []byte{tupleNew}, tuple([]byte{'x'})),
		"short value":         changeMessage(Insert, 7, []byte{tupleNew}, tuple(textColumn("abc")[:5])),
		"short relation id":   {msgInsert, 0, 0},
	} {
		if _, err := d.DecodeEvent(record); !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: DecodeEvent = %v, want ErrMalformed", name, err)
		}
	}
	for _, kind := range []byte{msgBeginPrepare, msgPrepare, msgCommitPrepared, msgRollbackPrepared, msgStreamPrepare} {
		if _, err := d.DecodeEvent([]byte{kind, 0, 0, 0, 1}); !errors.Is(err, ErrUnsupportedMessage) {
			t.Errorf("DecodeEvent(%q) = %v, want ErrUnsupportedMessage", kind, err)
		}
	}
}

// DecodeEvent must agree with Decode on every record Decode accepts.
func FuzzDecodeEvent(f *testing.F) {
	f.Add(changeMessage(Update, 7, []byte{tupleOld}, tuple(textColumn("1"), nullColumn), []byte{tupleNew}, tuple(textColumn("2"), unchangedColumn)))
	f.Add(inStream(9, changeMessage(Insert, 7, []byte{tupleNew}, tuple(textColumn("1")))))
	f.Add(streamCommit(9, 0x100))
	f.Fuzz(func(t *testing.T, record []byte) {
		fast, maps := NewDecoder(), NewDecoder()
		for _, d := range []*Decoder{fast, maps} {
			if _, err := d.DecodeEvent(relationMessage(7, "public", "users", "id", "email", "bio")); err != nil {
				t.Fatal(err)
			}
		}
		event, eventErr := fast.DecodeEvent(record)
		change, ok, err := maps.Decode(record)
		if err != nil || !ok {
			return
		}
		if eventErr != nil || event.Kind != EventChange || event.Op != change.Op {
			t.Fatalf("Decode = %+v, DecodeEvent = %+v, %v", change, event, eventErr)
		}
		if len(event.After) < len(change.After) || len(event.Before) < len(change.Before) {
			t.Fatalf("rows: Decode %v, DecodeEvent %+v", change, event)
		}
	})
}
