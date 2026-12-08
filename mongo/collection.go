// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// Collection is a handle on one collection; it holds no connection. Every
// method runs in the session the context carries (NewSessionContext), or an
// implicit one.
type Collection struct {
	db           *Database
	name         string
	readPref     ReadPreference
	readConcern  ReadConcern
	writeConcern *WriteConcern
}

// Name is the collection's name.
func (c *Collection) Name() string { return c.name }

// Database is the database the collection is in.
func (c *Collection) Database() *Database { return c.db }

// WithReadPreference returns a copy that reads with rp.
func (c *Collection) WithReadPreference(rp ReadPreference) *Collection {
	cc := *c
	cc.readPref = rp
	return &cc
}

// WithReadConcern returns a copy that reads with rc.
func (c *Collection) WithReadConcern(rc ReadConcern) *Collection {
	cc := *c
	cc.readConcern = rc
	return &cc
}

// WithWriteConcern returns a copy that writes with wc.
func (c *Collection) WithWriteConcern(wc *WriteConcern) *Collection {
	cc := *c
	cc.writeConcern = wc
	return &cc
}

func (c *Collection) client() *Client { return c.db.client }

func (c *Collection) rc() *ReadConcern {
	if c.readConcern.Level == "" {
		return nil
	}
	rc := c.readConcern
	return &rc
}

// toDoc encodes a filter, update or document; nil is the empty document
// where allowNil.
func toDoc(v any, allowNil bool) (bson.Raw, error) {
	if v == nil {
		if allowNil {
			return bson.Raw{5, 0, 0, 0, 0}, nil
		}
		return nil, ErrNilDocument
	}
	if r, ok := v.(bson.Raw); ok {
		return r, nil
	}
	b, err := bson.Marshal(v)
	if err != nil {
		return nil, err
	}
	return b, nil
}

// ensureID gives a document an _id if it has none, as the first field.
func ensureID(doc bson.Raw) (bson.Raw, any, error) {
	if v, err := doc.LookupErr("_id"); err == nil {
		x, err := v.Interface()
		return doc, x, err
	}
	id := bson.NewObjectID()
	out := make([]byte, 4, len(doc)+17)
	out = append(out, byte(bson.TypeObjectID))
	out = append(out, "_id"...)
	out = append(out, 0)
	out = append(out, id[:]...)
	out = append(out, doc[4:]...)
	binary.LittleEndian.PutUint32(out, uint32(len(out)))
	return out, id, nil
}

// InsertOneResult is the _id of the document inserted.
type InsertOneResult struct {
	InsertedID any
}

// InsertManyResult is the _ids of the documents inserted, in order.
type InsertManyResult struct {
	InsertedIDs []any
}

// InsertOptions are insert's settings.
type InsertOptions struct {
	// Ordered stops at the first failure; true when nil.
	Ordered                  *bool
	BypassDocumentValidation bool
	Comment                  any
}

// InsertOne inserts doc, giving it an ObjectID _id if it has none.
func (c *Collection) InsertOne(ctx context.Context, doc any, opts ...InsertOptions) (*InsertOneResult, error) {
	res, err := c.InsertMany(ctx, []any{doc}, opts...)
	if res != nil && len(res.InsertedIDs) == 1 {
		return &InsertOneResult{InsertedID: res.InsertedIDs[0]}, err
	}
	return nil, err
}

// InsertMany inserts docs, in batches the server accepts.
func (c *Collection) InsertMany(ctx context.Context, docs []any, opts ...InsertOptions) (*InsertManyResult, error) {
	if len(docs) == 0 {
		return nil, ErrEmptySlice
	}
	var o InsertOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	raws := make([][]byte, len(docs))
	ids := make([]any, len(docs))
	// The documents are encoded one after another into one buffer, each
	// sliced off with no room to grow into the next, rather than each into
	// a buffer of its own.
	var arena []byte
	for i, d := range docs {
		var raw bson.Raw
		switch r := d.(type) {
		case nil:
			return nil, ErrNilDocument
		case bson.Raw:
			raw = r
		default:
			start := len(arena)
			var err error
			if arena, err = bson.AppendDocument(arena, d); err != nil {
				return nil, err
			}
			raw = bson.Raw(arena[start:len(arena):len(arena)])
			if i == 0 && len(docs) > 1 {
				// Room for the rest at the size of the first, rather
				// than doubling the buffer on the way there.
				arena = slices.Grow(arena, len(arena)*(len(docs)-1))
			}
		}
		raw, id, err := ensureID(raw)
		if err != nil {
			return nil, err
		}
		raws[i], ids[i] = raw, id
	}
	cmd := bson.D{{Key: "insert", Value: c.name}}
	if o.Ordered != nil {
		cmd = append(cmd, bson.E{Key: "ordered", Value: *o.Ordered})
	}
	if o.BypassDocumentValidation {
		cmd = append(cmd, bson.E{Key: "bypassDocumentValidation", Value: true})
	}
	if o.Comment != nil {
		cmd = append(cmd, bson.E{Key: "comment", Value: o.Comment})
	}
	ordered := o.Ordered == nil || *o.Ordered
	_, err := c.writeBatches(ctx, cmd, "documents", raws, ordered, true)
	return &InsertManyResult{InsertedIDs: ids}, err
}

// batchResult adds up a write's replies.
type batchResult struct {
	n, nModified, nMatched int64
	upserted               map[int]any
}

// writeBatches sends a write command's statements in batches that fit the
// server's limits, retrying each where allowed, and joins their errors.
func (c *Collection) writeBatches(ctx context.Context, cmd bson.D, ident string, stmts [][]byte, ordered, retryable bool) (*batchResult, error) {
	cl := c.client()
	sess := sessionFrom(ctx)
	implicit := false
	if sess == nil {
		sess = cl.implicitSession()
		implicit = sess != nil
	}
	if implicit {
		defer sess.endImplicit()
	}
	unack := !c.writeConcern.acknowledged() && !sess.inTxn()
	maxBatch, maxBSON := 100_000, 16<<20
	cl.topo.mu.Lock()
	for _, s := range cl.topo.servers {
		if s.desc.kind == RSPrimary || s.desc.kind == Standalone || s.desc.kind == Mongos {
			maxBatch, maxBSON = s.desc.maxBatch, s.desc.maxBSON
			break
		}
	}
	cl.topo.mu.Unlock()
	maxPayload := 48_000_000 - 16*1024
	res := &batchResult{upserted: map[int]any{}}
	var we WriteException
	var lastReply bson.Raw
	for start := 0; start < len(stmts); {
		end, size := start, 0
		for end < len(stmts) && end-start < maxBatch {
			if len(stmts[end]) > maxBSON+16*1024 {
				return res, fmt.Errorf("mongo: document %d is %d bytes, over the server's %d", end, len(stmts[end]), maxBSON)
			}
			if end > start && size+len(stmts[end]) > maxPayload {
				break
			}
			size += len(stmts[end])
			end++
		}
		op := operation{db: c.db.name, cmd: cmd, seqs: []sequence{{identifier: ident, docs: stmts[start:end]}}, write: true, retryable: retryable, writeConcern: c.writeConcern, unacknowledged: unack}
		r, _, err := cl.execute(ctx, sess, op)
		if unack {
			if err != nil {
				return res, err
			}
			start = end
			continue
		}
		if r != nil {
			lastReply = r
			n, _ := r.Lookup("n").Int()
			res.n += n
			nm, _ := r.Lookup("nModified").Int()
			res.nModified += nm
			if arr, ok := r.Lookup("upserted").Document(); ok {
				elems, _ := arr.Elements()
				for _, e := range elems {
					d, _ := e.Value.Document()
					idx, _ := d.Lookup("index").Int()
					id, _ := d.Lookup("_id").Interface()
					res.upserted[start+int(idx)] = id
				}
			}
		}
		if err != nil {
			var batchWE *WriteException
			if !errors.As(err, &batchWE) {
				return res, err
			}
			for _, e := range batchWE.WriteErrors {
				e.Index += start
				we.WriteErrors = append(we.WriteErrors, e)
			}
			if batchWE.WriteConcernError != nil {
				we.WriteConcernError = batchWE.WriteConcernError
			}
			we.Labels = append(we.Labels, batchWE.Labels...)
			if ordered && len(batchWE.WriteErrors) > 0 {
				break
			}
		}
		start = end
	}
	res.nMatched = res.n - int64(len(res.upserted))
	if unack {
		return nil, nil
	}
	if we.WriteErrors != nil || we.WriteConcernError != nil {
		we.Raw = lastReply
		return res, &we
	}
	return res, nil
}

// UpdateResult is what an update or replace did.
type UpdateResult struct {
	MatchedCount  int64
	ModifiedCount int64
	UpsertedCount int64
	UpsertedID    any
}

// UpdateOptions are update's settings.
type UpdateOptions struct {
	Upsert                   bool
	ArrayFilters             []any
	Collation                any
	Hint                     any
	Let                      any
	Sort                     any // updateOne and replaceOne, MongoDB 8.0 and later
	BypassDocumentValidation bool
	Comment                  any
}

func updateStatement(filter bson.Raw, update any, multi bool, o UpdateOptions) ([]byte, error) {
	st := bson.D{{Key: "q", Value: filter}, {Key: "u", Value: update}}
	if multi {
		st = append(st, bson.E{Key: "multi", Value: true})
	}
	if o.Upsert {
		st = append(st, bson.E{Key: "upsert", Value: true})
	}
	if o.ArrayFilters != nil {
		st = append(st, bson.E{Key: "arrayFilters", Value: o.ArrayFilters})
	}
	if o.Collation != nil {
		st = append(st, bson.E{Key: "collation", Value: o.Collation})
	}
	if o.Hint != nil {
		st = append(st, bson.E{Key: "hint", Value: o.Hint})
	}
	if o.Sort != nil {
		st = append(st, bson.E{Key: "sort", Value: o.Sort})
	}
	return bson.Marshal(st)
}

// updateValue checks an update: operators, or a pipeline, never a plain
// document (a replacement) unless replace.
func updateValue(update any, replace bool) (any, error) {
	if update == nil {
		return nil, ErrNilDocument
	}
	t, b, err := bson.MarshalValue(update)
	if err != nil {
		return nil, err
	}
	if t == bson.TypeArray {
		if replace {
			return nil, errors.New("mongo: a replacement cannot be a pipeline")
		}
		return bson.RawValue{Type: t, Data: b}, nil
	}
	if t != bson.TypeDocument {
		return nil, fmt.Errorf("mongo: an update must be a document or a pipeline, not %s", t)
	}
	doc := bson.Raw(b)
	elems, err := doc.Elements()
	if err != nil {
		return nil, err
	}
	if replace {
		if len(elems) > 0 && strings.HasPrefix(elems[0].Key, "$") {
			return nil, errors.New("mongo: a replacement cannot hold update operators")
		}
	} else if len(elems) == 0 || !strings.HasPrefix(elems[0].Key, "$") {
		return nil, errors.New("mongo: an update must use update operators such as $set")
	}
	return doc, nil
}

func (c *Collection) update(ctx context.Context, filter, update any, multi, replace bool, opts []UpdateOptions) (*UpdateResult, error) {
	var o UpdateOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	f, err := toDoc(filter, true)
	if err != nil {
		return nil, err
	}
	u, err := updateValue(update, replace)
	if err != nil {
		return nil, err
	}
	st, err := updateStatement(f, u, multi, o)
	if err != nil {
		return nil, err
	}
	cmd := bson.D{{Key: "update", Value: c.name}}
	if o.BypassDocumentValidation {
		cmd = append(cmd, bson.E{Key: "bypassDocumentValidation", Value: true})
	}
	if o.Let != nil {
		cmd = append(cmd, bson.E{Key: "let", Value: o.Let})
	}
	if o.Comment != nil {
		cmd = append(cmd, bson.E{Key: "comment", Value: o.Comment})
	}
	res, err := c.writeBatches(ctx, cmd, "updates", [][]byte{st}, true, !multi)
	if res == nil {
		return nil, err
	}
	out := &UpdateResult{MatchedCount: res.nMatched, ModifiedCount: res.nModified, UpsertedCount: int64(len(res.upserted))}
	out.UpsertedID = res.upserted[0]
	return out, err
}

// UpdateOne updates the first document filter matches.
func (c *Collection) UpdateOne(ctx context.Context, filter, update any, opts ...UpdateOptions) (*UpdateResult, error) {
	return c.update(ctx, filter, update, false, false, opts)
}

// UpdateMany updates every document filter matches. It is not retried.
func (c *Collection) UpdateMany(ctx context.Context, filter, update any, opts ...UpdateOptions) (*UpdateResult, error) {
	return c.update(ctx, filter, update, true, false, opts)
}

// UpdateByID updates the document whose _id is id.
func (c *Collection) UpdateByID(ctx context.Context, id, update any, opts ...UpdateOptions) (*UpdateResult, error) {
	return c.update(ctx, bson.D{{Key: "_id", Value: id}}, update, false, false, opts)
}

// ReplaceOne replaces the first document filter matches with replacement.
func (c *Collection) ReplaceOne(ctx context.Context, filter, replacement any, opts ...UpdateOptions) (*UpdateResult, error) {
	return c.update(ctx, filter, replacement, false, true, opts)
}

// DeleteResult is how many documents a delete removed.
type DeleteResult struct {
	DeletedCount int64
}

// DeleteOptions are delete's settings.
type DeleteOptions struct {
	Collation any
	Hint      any
	Let       any
	Comment   any
}

func (c *Collection) delete(ctx context.Context, filter any, many bool, opts []DeleteOptions) (*DeleteResult, error) {
	var o DeleteOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	f, err := toDoc(filter, true)
	if err != nil {
		return nil, err
	}
	limit := int32(1)
	if many {
		limit = 0
	}
	st := bson.D{{Key: "q", Value: f}, {Key: "limit", Value: limit}}
	if o.Collation != nil {
		st = append(st, bson.E{Key: "collation", Value: o.Collation})
	}
	if o.Hint != nil {
		st = append(st, bson.E{Key: "hint", Value: o.Hint})
	}
	b, err := bson.Marshal(st)
	if err != nil {
		return nil, err
	}
	cmd := bson.D{{Key: "delete", Value: c.name}}
	if o.Let != nil {
		cmd = append(cmd, bson.E{Key: "let", Value: o.Let})
	}
	if o.Comment != nil {
		cmd = append(cmd, bson.E{Key: "comment", Value: o.Comment})
	}
	res, err := c.writeBatches(ctx, cmd, "deletes", [][]byte{b}, true, !many)
	if res == nil {
		return nil, err
	}
	return &DeleteResult{DeletedCount: res.n}, err
}

// DeleteOne deletes the first document filter matches.
func (c *Collection) DeleteOne(ctx context.Context, filter any, opts ...DeleteOptions) (*DeleteResult, error) {
	return c.delete(ctx, filter, false, opts)
}

// DeleteMany deletes every document filter matches. It is not retried.
func (c *Collection) DeleteMany(ctx context.Context, filter any, opts ...DeleteOptions) (*DeleteResult, error) {
	return c.delete(ctx, filter, true, opts)
}

// FindOptions are find's settings.
type FindOptions struct {
	Sort            any
	Projection      any
	Skip            int64
	Limit           int64
	BatchSize       int32
	Hint            any
	Collation       any
	MaxTime         time.Duration
	Comment         any
	AllowDiskUse    *bool
	NoCursorTimeout bool
	Let             any
	Min, Max        any
	ReturnKey       bool
	ShowRecordID    bool
	// Tailable keeps the cursor open at the end of a capped collection;
	// AwaitData makes each getMore wait up to MaxAwaitTime for more.
	Tailable     bool
	AwaitData    bool
	MaxAwaitTime time.Duration
}

// Find returns a cursor over the documents filter matches.
func (c *Collection) Find(ctx context.Context, filter any, opts ...FindOptions) (*Cursor, error) {
	var o FindOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	f, err := toDoc(filter, true)
	if err != nil {
		return nil, err
	}
	cmd := bson.D{{Key: "find", Value: c.name}, {Key: "filter", Value: f}}
	add := func(k string, v any) { cmd = append(cmd, bson.E{Key: k, Value: v}) }
	if o.Sort != nil {
		add("sort", o.Sort)
	}
	if o.Projection != nil {
		add("projection", o.Projection)
	}
	if o.Skip > 0 {
		add("skip", o.Skip)
	}
	if o.Limit > 0 {
		add("limit", o.Limit)
	} else if o.Limit < 0 {
		add("limit", -o.Limit)
		add("singleBatch", true)
	}
	if o.BatchSize > 0 {
		add("batchSize", o.BatchSize)
	}
	if o.Hint != nil {
		add("hint", o.Hint)
	}
	if o.Collation != nil {
		add("collation", o.Collation)
	}
	if o.MaxTime > 0 {
		add("maxTimeMS", int64(o.MaxTime/time.Millisecond))
	}
	if o.Comment != nil {
		add("comment", o.Comment)
	}
	if o.AllowDiskUse != nil {
		add("allowDiskUse", *o.AllowDiskUse)
	}
	if o.NoCursorTimeout {
		add("noCursorTimeout", true)
	}
	if o.Let != nil {
		add("let", o.Let)
	}
	if o.Min != nil {
		add("min", o.Min)
	}
	if o.Max != nil {
		add("max", o.Max)
	}
	if o.ReturnKey {
		add("returnKey", true)
	}
	if o.ShowRecordID {
		add("showRecordId", true)
	}
	if o.Tailable {
		add("tailable", true)
		if o.AwaitData {
			add("awaitData", true)
		}
	}
	cur, err := c.cursor(ctx, cmd, false)
	if err != nil {
		return nil, err
	}
	cur.batchSize = o.BatchSize
	cur.tailable = o.Tailable
	if o.AwaitData {
		cur.maxAwait = o.MaxAwaitTime
	}
	cur.comment = o.Comment
	return cur, nil
}

// cursor runs a command returning a cursor, in the context's session or an
// implicit one the cursor keeps until it ends.
func (c *Collection) cursor(ctx context.Context, cmd bson.D, write bool) (*Cursor, error) {
	cl := c.client()
	sess, owns := sessionFrom(ctx), false
	if sess == nil {
		sess = cl.implicitSession()
		owns = sess != nil
	}
	op := operation{db: c.db.name, cmd: cmd, retryable: !write, readPref: &c.readPref, readConcern: c.rc()}
	if write {
		op.write, op.writeConcern = true, c.writeConcern
	}
	r, srv, err := cl.execute(ctx, sess, op)
	if err != nil {
		if owns {
			sess.endImplicit()
		}
		return nil, err
	}
	return newCursor(cl, srv, sess, owns, append(bson.Raw(nil), r...))
}

// SingleResult is the document FindOne or a FindOneAnd… found.
type SingleResult struct {
	raw bson.Raw
	err error
}

// Decode unmarshals the document into v; ErrNoDocuments when there is none.
func (r *SingleResult) Decode(v any) error {
	if r.err != nil {
		return r.err
	}
	return bson.Unmarshal(r.raw, v)
}

// Raw returns the document.
func (r *SingleResult) Raw() (bson.Raw, error) { return r.raw, r.err }

// Err is the error, ErrNoDocuments when nothing matched.
func (r *SingleResult) Err() error { return r.err }

// FindOne returns the first document filter matches.
func (c *Collection) FindOne(ctx context.Context, filter any, opts ...FindOptions) *SingleResult {
	var o FindOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	o.Limit = -1
	o.BatchSize = 0
	cur, err := c.Find(ctx, filter, o)
	if err != nil {
		return &SingleResult{err: err}
	}
	defer cur.Close(ctx)
	if !cur.Next(ctx) {
		if err := cur.Err(); err != nil {
			return &SingleResult{err: err}
		}
		return &SingleResult{err: ErrNoDocuments}
	}
	return &SingleResult{raw: append(bson.Raw(nil), cur.Current...)}
}

// AggregateOptions are aggregate's settings.
type AggregateOptions struct {
	AllowDiskUse             *bool
	BatchSize                int32
	BypassDocumentValidation bool
	Collation                any
	MaxTime                  time.Duration
	MaxAwaitTime             time.Duration
	Comment                  any
	Hint                     any
	Let                      any
}

// Aggregate runs pipeline, a slice of stages, and returns a cursor over its
// output. A pipeline ending in $out or $merge is a write.
func (c *Collection) Aggregate(ctx context.Context, pipeline any, opts ...AggregateOptions) (*Cursor, error) {
	return aggregate(ctx, c.db, c.name, c, pipeline, opts)
}

// Aggregate runs a database-level pipeline, such as $currentOp or
// $documents.
func (db *Database) Aggregate(ctx context.Context, pipeline any, opts ...AggregateOptions) (*Cursor, error) {
	return aggregate(ctx, db, int32(1), db.Collection(""), pipeline, opts)
}

func aggregate(ctx context.Context, db *Database, target any, c *Collection, pipeline any, opts []AggregateOptions) (*Cursor, error) {
	var o AggregateOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	t, pb, err := bson.MarshalValue(pipeline)
	if err != nil {
		return nil, err
	}
	if t != bson.TypeArray {
		return nil, errors.New("mongo: a pipeline must be a slice of stages")
	}
	stages, _ := bson.Raw(pb).Elements()
	write := false
	if len(stages) > 0 {
		last, _ := stages[len(stages)-1].Value.Document()
		if el, _ := last.Elements(); len(el) > 0 && (el[0].Key == "$out" || el[0].Key == "$merge") {
			write = true
		}
	}
	cursorDoc := bson.D{}
	if o.BatchSize > 0 && !write {
		cursorDoc = append(cursorDoc, bson.E{Key: "batchSize", Value: o.BatchSize})
	}
	cmd := bson.D{{Key: "aggregate", Value: target}, {Key: "pipeline", Value: bson.RawValue{Type: t, Data: pb}}, {Key: "cursor", Value: cursorDoc}}
	add := func(k string, v any) { cmd = append(cmd, bson.E{Key: k, Value: v}) }
	if o.AllowDiskUse != nil {
		add("allowDiskUse", *o.AllowDiskUse)
	}
	if o.BypassDocumentValidation {
		add("bypassDocumentValidation", true)
	}
	if o.Collation != nil {
		add("collation", o.Collation)
	}
	if o.MaxTime > 0 {
		add("maxTimeMS", int64(o.MaxTime/time.Millisecond))
	}
	if o.Comment != nil {
		add("comment", o.Comment)
	}
	if o.Hint != nil {
		add("hint", o.Hint)
	}
	if o.Let != nil {
		add("let", o.Let)
	}
	cur, err := c.cursor(ctx, cmd, write)
	if err != nil {
		return nil, err
	}
	cur.batchSize = o.BatchSize
	cur.maxAwait = o.MaxAwaitTime
	cur.comment = o.Comment
	return cur, nil
}

// CountOptions are CountDocuments' settings.
type CountOptions struct {
	Skip, Limit int64
	Hint        any
	Collation   any
	MaxTime     time.Duration
	Comment     any
}

// CountDocuments counts the documents filter matches, exactly, with an
// aggregation.
func (c *Collection) CountDocuments(ctx context.Context, filter any, opts ...CountOptions) (int64, error) {
	var o CountOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	f, err := toDoc(filter, true)
	if err != nil {
		return 0, err
	}
	pipeline := bson.A{bson.D{{Key: "$match", Value: f}}}
	if o.Skip > 0 {
		pipeline = append(pipeline, bson.D{{Key: "$skip", Value: o.Skip}})
	}
	if o.Limit > 0 {
		pipeline = append(pipeline, bson.D{{Key: "$limit", Value: o.Limit}})
	}
	pipeline = append(pipeline, bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}})
	cur, err := c.Aggregate(ctx, pipeline, AggregateOptions{Collation: o.Collation, Hint: o.Hint, MaxTime: o.MaxTime, Comment: o.Comment})
	if err != nil {
		return 0, err
	}
	defer cur.Close(ctx)
	if !cur.Next(ctx) {
		return 0, cur.Err()
	}
	n, _ := cur.Current.Lookup("n").Int()
	return n, nil
}

// EstimatedDocumentCount is the collection's count from its metadata: fast,
// and possibly off after an unclean shutdown or in a sharded cluster.
func (c *Collection) EstimatedDocumentCount(ctx context.Context) (int64, error) {
	r, _, err := c.client().execute(ctx, sessionFrom(ctx), operation{db: c.db.name, cmd: bson.D{{Key: "count", Value: c.name}}, retryable: true, readPref: &c.readPref, readConcern: c.rc()})
	if err != nil {
		return 0, err
	}
	n, _ := r.Lookup("n").Int()
	return n, nil
}

// Distinct returns the distinct values of field among the documents filter
// matches.
func (c *Collection) Distinct(ctx context.Context, field string, filter any) ([]any, error) {
	f, err := toDoc(filter, true)
	if err != nil {
		return nil, err
	}
	r, _, err := c.client().execute(ctx, sessionFrom(ctx), operation{db: c.db.name, cmd: bson.D{{Key: "distinct", Value: c.name}, {Key: "key", Value: field}, {Key: "query", Value: f}}, retryable: true, readPref: &c.readPref, readConcern: c.rc()})
	if err != nil {
		return nil, err
	}
	var out struct {
		Values []any `bson:"values"`
	}
	if err := bson.Unmarshal(r, &out); err != nil {
		return nil, err
	}
	return out.Values, nil
}

// FindOneAndOptions are the findAndModify settings.
type FindOneAndOptions struct {
	Sort         any
	Projection   any
	Upsert       bool
	ArrayFilters []any
	Collation    any
	Hint         any
	MaxTime      time.Duration
	Let          any
	Comment      any
	// ReturnAfter returns the document as it is after the change, rather
	// than before.
	ReturnAfter              bool
	BypassDocumentValidation bool
}

func (c *Collection) findAndModify(ctx context.Context, filter any, change bson.E, opts []FindOneAndOptions) *SingleResult {
	var o FindOneAndOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	f, err := toDoc(filter, true)
	if err != nil {
		return &SingleResult{err: err}
	}
	cmd := bson.D{{Key: "findAndModify", Value: c.name}, {Key: "query", Value: f}, change}
	add := func(k string, v any) { cmd = append(cmd, bson.E{Key: k, Value: v}) }
	if change.Key == "update" {
		if o.ReturnAfter {
			add("new", true)
		}
		if o.Upsert {
			add("upsert", true)
		}
		if o.ArrayFilters != nil {
			add("arrayFilters", o.ArrayFilters)
		}
		if o.BypassDocumentValidation {
			add("bypassDocumentValidation", true)
		}
	}
	if o.Sort != nil {
		add("sort", o.Sort)
	}
	if o.Projection != nil {
		add("fields", o.Projection)
	}
	if o.Collation != nil {
		add("collation", o.Collation)
	}
	if o.Hint != nil {
		add("hint", o.Hint)
	}
	if o.MaxTime > 0 {
		add("maxTimeMS", int64(o.MaxTime/time.Millisecond))
	}
	if o.Let != nil {
		add("let", o.Let)
	}
	if o.Comment != nil {
		add("comment", o.Comment)
	}
	r, _, err := c.client().execute(ctx, sessionFrom(ctx), operation{db: c.db.name, cmd: cmd, write: true, retryable: true, writeConcern: c.writeConcern})
	if err != nil {
		return &SingleResult{err: err}
	}
	v, ok := r.Lookup("value").Document()
	if !ok {
		return &SingleResult{err: ErrNoDocuments}
	}
	return &SingleResult{raw: append(bson.Raw(nil), v...)}
}

// FindOneAndUpdate updates one document and returns it, before the update
// unless ReturnAfter.
func (c *Collection) FindOneAndUpdate(ctx context.Context, filter, update any, opts ...FindOneAndOptions) *SingleResult {
	u, err := updateValue(update, false)
	if err != nil {
		return &SingleResult{err: err}
	}
	return c.findAndModify(ctx, filter, bson.E{Key: "update", Value: u}, opts)
}

// FindOneAndReplace replaces one document and returns it.
func (c *Collection) FindOneAndReplace(ctx context.Context, filter, replacement any, opts ...FindOneAndOptions) *SingleResult {
	u, err := updateValue(replacement, true)
	if err != nil {
		return &SingleResult{err: err}
	}
	return c.findAndModify(ctx, filter, bson.E{Key: "update", Value: u}, opts)
}

// FindOneAndDelete deletes one document and returns it.
func (c *Collection) FindOneAndDelete(ctx context.Context, filter any, opts ...FindOneAndOptions) *SingleResult {
	return c.findAndModify(ctx, filter, bson.E{Key: "remove", Value: true}, opts)
}

// Drop drops the collection; a collection that does not exist is not an
// error.
func (c *Collection) Drop(ctx context.Context) error {
	_, _, err := c.client().execute(ctx, sessionFrom(ctx), operation{db: c.db.name, cmd: bson.D{{Key: "drop", Value: c.name}}, write: true, writeConcern: c.writeConcern})
	if hasCode(err, 26) { // NamespaceNotFound
		return nil
	}
	return err
}
