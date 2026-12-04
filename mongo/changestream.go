// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// ChangeStreamOptions are a change stream's settings.
type ChangeStreamOptions struct {
	// FullDocument is "default", "updateLookup" (the document as it is now,
	// for an update), "whenAvailable" or "required" (the post-image, MongoDB
	// 6.0 and later, which the collection must record).
	FullDocument string
	// FullDocumentBeforeChange is "off", "whenAvailable" or "required": the
	// pre-image of an update, replace or delete.
	FullDocumentBeforeChange string
	// ResumeAfter resumes after the event whose resume token this is.
	ResumeAfter bson.Raw
	// StartAfter is ResumeAfter that may also start after an invalidate.
	StartAfter bson.Raw
	// StartAtOperationTime starts at a cluster time.
	StartAtOperationTime *bson.Timestamp
	// ShowExpandedEvents reports DDL beyond drop and rename: create,
	// createIndexes, modify, shardCollection and the rest (6.0 and later).
	ShowExpandedEvents bool
	BatchSize          int32
	// MaxAwaitTime is how long each getMore waits for an event; the
	// server's default is one second.
	MaxAwaitTime time.Duration
	Collation    any
	Comment      any
}

// ChangeStream follows the changes to a collection, a database or the whole
// deployment, resuming by itself after a failover or a lost connection, as
// the change streams spec says.
type ChangeStream struct {
	client   *Client
	db       *Database
	target   any // collection name, or 1 for a database or the cluster
	pipeline bson.A
	opts     ChangeStreamOptions
	cluster  bool
	cursor   *Cursor
	token    bson.Raw
	opTime   *bson.Timestamp
	returned bool
	err      error
	closed   bool
	rp       ReadPreference

	// Current is the event Next moved to, valid until the next call.
	Current bson.Raw
}

// Watch opens a change stream on the collection. pipeline is extra stages,
// such as a $match, run after $changeStream; nil for none.
func (c *Collection) Watch(ctx context.Context, pipeline any, opts ...ChangeStreamOptions) (*ChangeStream, error) {
	return newChangeStream(ctx, c.db, c.name, false, pipeline, opts)
}

// Watch opens a change stream on every collection of the database.
func (db *Database) Watch(ctx context.Context, pipeline any, opts ...ChangeStreamOptions) (*ChangeStream, error) {
	return newChangeStream(ctx, db, int32(1), false, pipeline, opts)
}

// Watch opens a change stream on every database of the deployment.
func (c *Client) Watch(ctx context.Context, pipeline any, opts ...ChangeStreamOptions) (*ChangeStream, error) {
	return newChangeStream(ctx, c.Database("admin"), int32(1), true, pipeline, opts)
}

func newChangeStream(ctx context.Context, db *Database, target any, cluster bool, pipeline any, opts []ChangeStreamOptions) (*ChangeStream, error) {
	cs := &ChangeStream{client: db.client, db: db, target: target, cluster: cluster, rp: db.readPref}
	if len(opts) > 0 {
		cs.opts = opts[0]
	}
	if pipeline != nil {
		t, b, err := bson.MarshalValue(pipeline)
		if err != nil {
			return nil, err
		}
		if t != bson.TypeArray {
			return nil, errors.New("mongo: a pipeline must be a slice of stages")
		}
		if err := bson.Unmarshal(wrapArray(b), &struct {
			P *bson.A `bson:"p"`
		}{P: &cs.pipeline}); err != nil {
			return nil, err
		}
	}
	if cs.opts.ResumeAfter != nil {
		cs.token = cs.opts.ResumeAfter
	} else if cs.opts.StartAfter != nil {
		cs.token = cs.opts.StartAfter
	}
	if err := cs.open(ctx, false); err != nil {
		return nil, err
	}
	return cs, nil
}

// wrapArray makes the document {p: array} around an encoded array.
func wrapArray(arr []byte) []byte {
	n := 4 + 1 + 2 + len(arr) + 1
	out := make([]byte, 0, n)
	out = append(out, byte(n), byte(n>>8), byte(n>>16), byte(n>>24), byte(bson.TypeArray), 'p', 0)
	out = append(out, arr...)
	return append(out, 0)
}

func (cs *ChangeStream) open(ctx context.Context, resuming bool) error {
	stage := bson.D{}
	if cs.cluster {
		stage = append(stage, bson.E{Key: "allChangesForCluster", Value: true})
	}
	if cs.opts.FullDocument != "" {
		stage = append(stage, bson.E{Key: "fullDocument", Value: cs.opts.FullDocument})
	}
	if cs.opts.FullDocumentBeforeChange != "" {
		stage = append(stage, bson.E{Key: "fullDocumentBeforeChange", Value: cs.opts.FullDocumentBeforeChange})
	}
	if cs.opts.ShowExpandedEvents {
		stage = append(stage, bson.E{Key: "showExpandedEvents", Value: true})
	}
	switch {
	case resuming && cs.token != nil:
		if cs.opts.StartAfter != nil && !cs.returned {
			stage = append(stage, bson.E{Key: "startAfter", Value: cs.token})
		} else {
			stage = append(stage, bson.E{Key: "resumeAfter", Value: cs.token})
		}
	case resuming && cs.opTime != nil:
		stage = append(stage, bson.E{Key: "startAtOperationTime", Value: *cs.opTime})
	case cs.opts.ResumeAfter != nil:
		stage = append(stage, bson.E{Key: "resumeAfter", Value: cs.opts.ResumeAfter})
	case cs.opts.StartAfter != nil:
		stage = append(stage, bson.E{Key: "startAfter", Value: cs.opts.StartAfter})
	case cs.opts.StartAtOperationTime != nil:
		stage = append(stage, bson.E{Key: "startAtOperationTime", Value: *cs.opts.StartAtOperationTime})
	}
	pipeline := append(bson.A{bson.D{{Key: "$changeStream", Value: stage}}}, cs.pipeline...)
	cursorDoc := bson.D{}
	if cs.opts.BatchSize > 0 {
		cursorDoc = append(cursorDoc, bson.E{Key: "batchSize", Value: cs.opts.BatchSize})
	}
	cmd := bson.D{{Key: "aggregate", Value: cs.target}, {Key: "pipeline", Value: pipeline}, {Key: "cursor", Value: cursorDoc}}
	if cs.opts.Collation != nil {
		cmd = append(cmd, bson.E{Key: "collation", Value: cs.opts.Collation})
	}
	if cs.opts.Comment != nil {
		cmd = append(cmd, bson.E{Key: "comment", Value: cs.opts.Comment})
	}
	coll := cs.db.Collection("")
	coll.readPref = cs.rp
	cur, err := coll.cursor(ctx, cmd, false)
	if err != nil {
		return err
	}
	cur.batchSize = cs.opts.BatchSize
	cur.maxAwait = cs.opts.MaxAwaitTime
	cur.comment = cs.opts.Comment
	cur.tailable = true
	if cs.token == nil && cs.opTime == nil && cs.opts.StartAtOperationTime == nil && cur.postBatchResumeToken == nil {
		// Remember where the stream started, to resume from before the
		// first event.
		if s := cur.sess; s != nil && s.operationTime != nil {
			t := *s.operationTime
			cs.opTime = &t
		}
	}
	cs.cursor = cur
	cs.takeBatchToken()
	return nil
}

// takeBatchToken advances the token to the batch's postBatchResumeToken once
// the batch is used up.
func (cs *ChangeStream) takeBatchToken() {
	if cs.cursor.RemainingBatchLength() == 0 && cs.cursor.postBatchResumeToken != nil {
		cs.token = cs.cursor.postBatchResumeToken
	}
}

// Next waits for the next event; false on an error, which Err returns, or
// once the stream is closed.
func (cs *ChangeStream) Next(ctx context.Context) bool {
	for {
		if cs.TryNext(ctx) {
			return true
		}
		if cs.err != nil || cs.closed || ctx.Err() != nil {
			if cs.err == nil && ctx.Err() != nil {
				cs.err = ctx.Err()
			}
			return false
		}
	}
}

// TryNext returns the next event if one arrives within one getMore; false
// with no error when none did.
func (cs *ChangeStream) TryNext(ctx context.Context) bool {
	if cs.closed || cs.err != nil {
		return false
	}
	for attempt := 0; ; attempt++ {
		ok := cs.cursor.TryNext(ctx)
		if ok {
			id, err := cs.cursor.Current.LookupErr("_id")
			doc, isDoc := id.Document()
			if err != nil || !isDoc {
				cs.err = errors.New("mongo: change stream event has no resume token: a pipeline must not remove _id")
				_ = cs.cursor.Close(ctx)
				return false
			}
			cs.token = append(bson.Raw(nil), doc...)
			cs.Current = cs.cursor.Current
			cs.returned = true
			cs.takeBatchToken()
			return true
		}
		err := cs.cursor.Err()
		if err == nil {
			cs.takeBatchToken()
			if cs.cursor.ID() == 0 {
				cs.err = errors.New("mongo: change stream ended on the server")
			}
			return false
		}
		if attempt > 0 || !resumable(err) || ctx.Err() != nil {
			cs.err = err
			return false
		}
		_ = cs.cursor.Close(ctx)
		if err := cs.open(ctx, true); err != nil {
			cs.err = err
			return false
		}
	}
}

// resumable is an error after which the change stream spec resumes.
func resumable(err error) bool {
	if IsNetworkError(err) || HasErrorLabel(err, LabelResumableChangeStream) {
		return true
	}
	var ce *CommandError
	if errors.As(err, &ce) {
		return slices.Contains([]int32{6, 7, 89, 91, 189, 262, 9001, 10107, 11600, 11602, 13435, 13436, 63, 150, 13388, 234, 133, 43}, ce.Code)
	}
	return false
}

// Decode unmarshals the current event into v, such as a *ChangeEvent.
func (cs *ChangeStream) Decode(v any) error { return bson.Unmarshal(cs.Current, v) }

// ResumeToken is the token to resume after the last event returned, or the
// server's newest when a batch ended: save it, and pass it as ResumeAfter.
func (cs *ChangeStream) ResumeToken() bson.Raw { return cs.token }

// Err is the error that ended Next.
func (cs *ChangeStream) Err() error { return cs.err }

// Close kills the stream's cursor.
func (cs *ChangeStream) Close(ctx context.Context) error {
	if cs.closed {
		return nil
	}
	cs.closed = true
	return cs.cursor.Close(ctx)
}

// ChangeEvent is a change stream event, for ChangeStream.Decode.
type ChangeEvent struct {
	// ID is the resume token.
	ID            bson.Raw       `bson:"_id"`
	OperationType string         `bson:"operationType"`
	ClusterTime   bson.Timestamp `bson:"clusterTime"`
	// WallTime is when the server applied the change (6.0 and later).
	WallTime time.Time `bson:"wallTime"`
	NS       Namespace `bson:"ns"`
	// To is the new namespace of a rename.
	To                       *Namespace         `bson:"to,omitempty"`
	DocumentKey              bson.Raw           `bson:"documentKey"`
	FullDocument             bson.Raw           `bson:"fullDocument"`
	FullDocumentBeforeChange bson.Raw           `bson:"fullDocumentBeforeChange"`
	UpdateDescription        *UpdateDescription `bson:"updateDescription,omitempty"`
	TxnNumber                *int64             `bson:"txnNumber,omitempty"`
	LSID                     bson.Raw           `bson:"lsid"`
	// OperationDescription describes an expanded DDL event.
	OperationDescription bson.Raw `bson:"operationDescription"`
}

// Namespace is a database and collection.
type Namespace struct {
	DB   string `bson:"db"`
	Coll string `bson:"coll"`
}

// UpdateDescription is what an update changed.
type UpdateDescription struct {
	UpdatedFields   bson.Raw `bson:"updatedFields"`
	RemovedFields   []string `bson:"removedFields"`
	TruncatedArrays []struct {
		Field   string `bson:"field"`
		NewSize int32  `bson:"newSize"`
	} `bson:"truncatedArrays"`
}
