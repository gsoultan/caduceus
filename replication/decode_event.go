// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

import "encoding/binary"

// DecodeEvent decodes one pgoutput message without allocating: the fast path,
// for a consumer that reads values where they lie, or decodes them by type,
// rather than collecting maps of strings as Decode does.
//
// It reads protocol versions 1 to 4, streamed transactions included: start
// the stream with PgoutputOptions Streaming "on" (version 2) or "parallel"
// (version 4) and a transaction too large for logical_decoding_work_mem
// arrives in chunks while it is still running, rather than being spilled to
// disk on the server and sent whole after its commit. Its changes are
// Streamed, and stand only once EventStreamCommit says so.
//
// The Event is valid until the next call: see Event. Two-phase messages, which
// arrive only with TwoPhase, return ErrUnsupportedMessage; parse those with
// ParseMessage. DecodeEvent and Decode may be mixed on one Decoder only outside
// a stream.
func (d *Decoder) DecodeEvent(record []byte) (Event, error) {
	if len(record) == 0 {
		return Event{}, ErrMalformed
	}
	body := record[1:]
	r := reader{data: body}
	switch record[0] {
	case msgBegin:
		tx, err := parseBegin(body)
		if err != nil {
			return Event{}, err
		}
		d.current = tx
		return Event{Kind: EventBegin, Transaction: tx}, nil

	case msgCommit:
		r.take(1 + 8) // flags, commit LSN
		end := LSN(r.uint64())
		if r.take(8); r.err != nil {
			return Event{}, r.err
		}
		d.commitEnd = end
		return Event{Kind: EventCommit, Transaction: d.current, CommitEnd: end}, nil

	case msgStreamStart:
		xid := r.uint32()
		if r.take(1); r.err != nil {
			return Event{}, r.err
		}
		d.inStream, d.streamXID = true, xid
		return Event{Kind: EventStreamStart, Transaction: Transaction{XID: xid}}, nil

	case msgStreamStop:
		d.inStream = false
		return Event{Kind: EventStreamStop, Transaction: Transaction{XID: d.streamXID}}, nil

	case msgStreamCommit:
		xid := r.uint32()
		r.take(1 + 8) // flags, commit LSN
		end := LSN(r.uint64())
		committed := r.timestamp()
		if r.err != nil {
			return Event{}, r.err
		}
		d.commitEnd = end
		return Event{Kind: EventStreamCommit, Transaction: Transaction{XID: xid, Committed: committed}, CommitEnd: end}, nil

	case msgStreamAbort:
		// Version 4 adds the abort's LSN and time, which nothing here needs.
		xid, sub := r.uint32(), r.uint32()
		if r.err != nil {
			return Event{}, r.err
		}
		return Event{Kind: EventStreamAbort, Transaction: Transaction{XID: xid}, SubXID: sub}, nil

	case msgBeginPrepare, msgPrepare, msgCommitPrepared, msgRollbackPrepared, msgStreamPrepare:
		return Event{}, ErrUnsupportedMessage
	}

	// What follows carries, inside a stream, the xid it was made in first.
	var sub uint32
	if d.inStream {
		if sub = r.uint32(); r.err != nil {
			return Event{}, r.err
		}
	}
	switch record[0] {
	case msgRelation:
		rel, err := parseRelation(r.data)
		if err != nil {
			return Event{}, err
		}
		d.relations[rel.ID] = rel
		return d.inTransaction(Event{Kind: EventRelation, Relation: rel}, sub), nil

	case msgInsert, msgUpdate, msgDelete:
		if len(r.data) < 4 {
			return Event{}, ErrMalformed
		}
		rel, ok := d.relations[binary.BigEndian.Uint32(r.data)]
		if !ok {
			return Event{}, nil
		}
		r.data = r.data[4:]
		event := d.inTransaction(Event{Kind: EventChange, Op: Op(record[0]), Relation: rel}, sub)
		d.decodeRows(&r, &event)
		if r.err != nil {
			return Event{}, r.err
		}
		return event, nil
	}
	return Event{}, nil
}

// inTransaction stamps an event with the transaction it is in: the Begin's,
// or, inside a stream, the streamed transaction's and the subtransaction's.
func (d *Decoder) inTransaction(event Event, sub uint32) Event {
	if d.inStream {
		event.Streamed, event.Transaction, event.SubXID = true, Transaction{XID: d.streamXID}, sub
		return event
	}
	event.Transaction = d.current
	return event
}

// decodeRows reads an Insert, Update or Delete's rows into the decoder's
// buffers.
func (d *Decoder) decodeRows(r *reader, event *Event) {
	if event.Op != Insert {
		switch kind := r.peek(); kind {
		case tupleKey, tupleOld:
			r.byte()
			event.BeforeKind = kind
			d.before = r.appendColumns(d.before[:0])
			event.Before = d.before
		default:
			if event.Op == Delete {
				r.err = ErrMalformed
				return
			}
		}
	}
	if event.Op == Delete {
		return
	}
	if r.byte() != tupleNew {
		r.err = ErrMalformed
		return
	}
	d.after = r.appendColumns(d.after[:0])
	event.After = d.after
}

// appendColumns reads a tuple's columns onto dst, each value aliasing the
// record.
func (r *reader) appendColumns(dst []TupleColumn) []TupleColumn {
	count := int(r.uint16())
	if r.err != nil || count > len(r.data) {
		r.err = ErrMalformed
		return dst
	}
	for range count {
		column := TupleColumn{Kind: r.byte()}
		switch column.Kind {
		case TupleNull, TupleUnchanged:
		case TupleText, TupleBinary:
			column.Data = r.take(int(int32(r.uint32())))
		default:
			r.err = ErrMalformed
		}
		if r.err != nil {
			return dst
		}
		dst = append(dst, column)
	}
	return dst
}
