// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// Cursor iterates the documents of a find, an aggregate or a listing,
// fetching further batches from the server as it goes.
//
//	for cur.Next(ctx) {
//		var doc T
//		if err := cur.Decode(&doc); err != nil { … }
//	}
//	if err := cur.Err(); err != nil { … }
//
// A Cursor belongs to one goroutine; Close it unless it ran to the end.
type Cursor struct {
	client    *Client
	server    *server
	sess      *Session
	ownsSess  bool
	db, coll  string
	id        int64
	batch     []bson.Raw
	pos       int
	batchSize int32
	maxAwait  time.Duration
	comment   any
	tailable  bool
	err       error
	closed    bool

	// Current is the document Next moved to. It is valid until the next
	// call to Next.
	Current bson.Raw

	// postBatchResumeToken and onBatch serve change streams.
	postBatchResumeToken bson.Raw
	onBatch              func(r bson.Raw)
}

func newCursor(c *Client, srv *server, sess *Session, owns bool, r bson.Raw) (*Cursor, error) {
	cur := &Cursor{client: c, server: srv, sess: sess, ownsSess: owns}
	if err := cur.read(r, "firstBatch"); err != nil {
		return nil, err
	}
	if cur.id == 0 && owns {
		sess.endImplicit()
		cur.ownsSess = false
	}
	return cur, nil
}

func (cur *Cursor) read(r bson.Raw, key string) error {
	doc, ok := r.Lookup("cursor").Document()
	if !ok {
		return errors.New("mongo: reply has no cursor")
	}
	id, _ := doc.Lookup("id").Int()
	cur.id = id
	if ns, ok := doc.Lookup("ns").StringValue(); ok {
		cur.db, cur.coll, _ = strings.Cut(ns, ".")
	}
	cur.batch = cur.batch[:0]
	cur.pos = 0
	if arr, ok := doc.Lookup(key).Document(); ok {
		elems, err := arr.Elements()
		if err != nil {
			return err
		}
		for _, e := range elems {
			if d, ok := e.Value.Document(); ok {
				cur.batch = append(cur.batch, d)
			}
		}
	}
	if tok, ok := doc.Lookup("postBatchResumeToken").Document(); ok {
		cur.postBatchResumeToken = append(bson.Raw(nil), tok...)
	}
	if cur.onBatch != nil {
		cur.onBatch(doc)
	}
	return nil
}

// ID is the server's cursor id, zero once the server has nothing more.
func (cur *Cursor) ID() int64 { return cur.id }

// RemainingBatchLength is how many documents Next can return without
// asking the server.
func (cur *Cursor) RemainingBatchLength() int { return len(cur.batch) - cur.pos }

// Next moves to the next document, fetching a batch if needed; false at the
// end or on an error, which Err returns.
func (cur *Cursor) Next(ctx context.Context) bool {
	for {
		if cur.closed || cur.err != nil {
			return false
		}
		if cur.pos < len(cur.batch) {
			cur.Current = cur.batch[cur.pos]
			cur.pos++
			return true
		}
		if cur.id == 0 {
			cur.release()
			return false
		}
		if err := cur.getMore(ctx); err != nil {
			cur.err = err
			return false
		}
		if len(cur.batch) == 0 && cur.tailable {
			// An empty batch on a tailable cursor: let the caller decide.
			return false
		}
	}
}

// TryNext is Next for a tailable cursor: it fetches at most one batch, and
// returns false without an error when the batch is empty.
func (cur *Cursor) TryNext(ctx context.Context) bool {
	if cur.closed || cur.err != nil {
		return false
	}
	if cur.pos < len(cur.batch) {
		cur.Current = cur.batch[cur.pos]
		cur.pos++
		return true
	}
	if cur.id == 0 {
		cur.release()
		return false
	}
	if err := cur.getMore(ctx); err != nil {
		cur.err = err
		return false
	}
	if cur.pos < len(cur.batch) {
		cur.Current = cur.batch[cur.pos]
		cur.pos++
		return true
	}
	return false
}

func (cur *Cursor) getMore(ctx context.Context) error {
	cmd := bson.D{{Key: "getMore", Value: cur.id}, {Key: "collection", Value: cur.coll}}
	if cur.batchSize > 0 {
		cmd = append(cmd, bson.E{Key: "batchSize", Value: cur.batchSize})
	}
	if cur.maxAwait > 0 {
		cmd = append(cmd, bson.E{Key: "maxTimeMS", Value: int64(cur.maxAwait / time.Millisecond)})
	}
	if cur.comment != nil {
		cmd = append(cmd, bson.E{Key: "comment", Value: cur.comment})
	}
	r, _, err := cur.client.execute(ctx, cur.sess, operation{db: cur.db, cmd: cmd, server: cur.server, noSession: cur.sess == nil})
	if err != nil {
		if hasCode(err, 43) { // CursorNotFound: the server forgot it.
			cur.id = 0
		}
		return err
	}
	return cur.read(r, "nextBatch")
}

// Decode unmarshals the current document into v.
func (cur *Cursor) Decode(v any) error { return bson.Unmarshal(cur.Current, v) }

// Err is the error that ended Next.
func (cur *Cursor) Err() error { return cur.err }

// All reads every remaining document into results, a pointer to a slice,
// and closes the cursor.
func (cur *Cursor) All(ctx context.Context, results any) error {
	defer cur.Close(ctx)
	return cur.appendAll(ctx, results)
}

// Close kills the cursor on the server if it is still open there.
func (cur *Cursor) Close(ctx context.Context) error {
	if cur.closed {
		return nil
	}
	cur.closed = true
	var err error
	if cur.id != 0 {
		kctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_, _, err = cur.client.execute(kctx, cur.sess, operation{db: cur.db, cmd: bson.D{{Key: "killCursors", Value: cur.coll}, {Key: "cursors", Value: bson.A{cur.id}}}, server: cur.server, noSession: cur.sess == nil})
		cancel()
		cur.id = 0
	}
	cur.release()
	return err
}

func (cur *Cursor) release() {
	if cur.ownsSess {
		cur.sess.endImplicit()
		cur.ownsSess = false
	}
}
