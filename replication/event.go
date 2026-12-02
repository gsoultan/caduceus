// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

// EventKind is what a pgoutput message was, as Decoder.DecodeEvent reports it.
type EventKind uint8

// The kinds of Event.
const (
	// EventSkipped is a message with nothing for the caller: Origin, Type,
	// Truncate, a logical decoding message, or a change to a relation the
	// stream never described.
	EventSkipped EventKind = iota
	// EventBegin starts a transaction; Transaction describes it.
	EventBegin
	// EventCommit ends the transaction; CommitEnd may be confirmed once every
	// change before it is handled.
	EventCommit
	// EventRelation is a Relation message; Relation is what it described.
	EventRelation
	// EventChange is a row change: Op, Relation, Before and After.
	EventChange
	// EventStreamStart opens a chunk of the in-progress transaction
	// Transaction.XID; the changes up to EventStreamStop are Streamed.
	EventStreamStart
	// EventStreamStop closes the chunk.
	EventStreamStop
	// EventStreamCommit commits the streamed transaction Transaction.XID: every
	// change streamed for it, whatever its SubXID, now stands. CommitEnd may be
	// confirmed once they are handled.
	EventStreamCommit
	// EventStreamAbort aborts SubXID of the streamed transaction
	// Transaction.XID: the whole transaction when SubXID equals it, otherwise
	// the changes streamed with that SubXID alone.
	EventStreamAbort
)

// Event is one decoded pgoutput message, as Decoder.DecodeEvent returns it.
//
// It allocates nothing: Before and After are the decoder's own buffers and
// each column's Data aliases the record, so an Event is valid only until the
// next DecodeEvent and until the record's buffer is reused, which for
// wire.Conn.Receive is the next Receive. Copy what must outlive it.
//
// Columns are positional, one per column of Relation, in its order; a
// column's Kind is TupleNull, TupleText, TupleBinary, with binary on, or
// TupleUnchanged, a TOASTed value that did not change and was not sent. Under
// BeforeKind TupleKey only the columns that Relation.Key marks hold the old
// value; pgoutput sends the rest as NULL, which says nothing about them.
// Relation.Types names each column's type, for codec.Natural or codec.Scan.
type Event struct {
	Kind EventKind
	// Op is the change, for EventChange.
	Op Op
	// Relation is the changed table, for EventChange and EventRelation.
	Relation *Relation
	// Transaction is the transaction a change belongs to. Inside a stream, and
	// for the stream events, only its XID is known: the top-level transaction.
	Transaction Transaction
	// Streamed is a change, or relation, of a transaction still in progress,
	// sent ahead of its commit because it outgrew logical_decoding_work_mem.
	// Hold it until EventStreamCommit for Transaction.XID; it may yet abort.
	Streamed bool
	// SubXID is the subtransaction a streamed change was made in, the same as
	// Transaction.XID when it was made at top level; for EventStreamAbort, the
	// subtransaction aborted.
	SubXID uint32
	// BeforeKind is TupleKey or TupleOld when Before was sent, 0 otherwise.
	BeforeKind byte
	// Before is the old row, for an Update or Delete whose REPLICA IDENTITY
	// sends it; After the new row, for an Insert or Update.
	Before, After []TupleColumn
	// CommitEnd is what to confirm, for EventCommit and EventStreamCommit.
	CommitEnd LSN
}
