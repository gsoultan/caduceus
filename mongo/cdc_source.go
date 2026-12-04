// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"

	"github.com/gsoultan/caduceus/cdc"
	"github.com/gsoultan/caduceus/mongo/bson"
)

// CDCOptions choose what a CDC source follows.
type CDCOptions struct {
	// Database and Collection narrow the stream: both empty follows the
	// whole deployment, Database alone one database.
	Database   string
	Collection string
	// Resume is a Position a source gave before: the stream resumes after
	// it. Empty starts now.
	Resume cdc.Position
	// FullDocument and FullDocumentBeforeChange are as in
	// ChangeStreamOptions. With FullDocument "updateLookup" or "required",
	// an Update carries the whole document in After; otherwise only the
	// fields it changed, with Removed. With FullDocumentBeforeChange set,
	// Before holds the pre-image.
	FullDocument             string
	FullDocumentBeforeChange string
	// Pipeline is extra stages, such as a $match on operationType.
	Pipeline any
	// ShowExpandedEvents reports every DDL as a cdc.DDL change.
	ShowExpandedEvents bool
}

// ErrInvalidated is returned by a CDC source after its collection or
// database was dropped or renamed: the stream cannot go on, and a new one
// must be started.
var ErrInvalidated = errors.New("mongo: change stream invalidated")

// NewCDCSource follows changes as a cdc.Source. Each Change carries a
// Position, the event's resume token, from which a later source resumes
// exactly after it. Values are decoded as bson.Unmarshal decodes into an M:
// nested documents are bson.M, arrays bson.A.
func (c *Client) NewCDCSource(ctx context.Context, opts CDCOptions) (cdc.Source, error) {
	so := ChangeStreamOptions{FullDocument: opts.FullDocument, FullDocumentBeforeChange: opts.FullDocumentBeforeChange, ShowExpandedEvents: opts.ShowExpandedEvents}
	if opts.Resume != "" {
		tok, err := ParsePosition(opts.Resume)
		if err != nil {
			return nil, err
		}
		so.ResumeAfter = tok
	}
	var cs *ChangeStream
	var err error
	switch {
	case opts.Collection != "":
		if opts.Database == "" {
			return nil, errors.New("mongo: CDCOptions.Collection needs Database")
		}
		cs, err = c.Database(opts.Database).Collection(opts.Collection).Watch(ctx, opts.Pipeline, so)
	case opts.Database != "":
		cs, err = c.Database(opts.Database).Watch(ctx, opts.Pipeline, so)
	default:
		cs, err = c.Watch(ctx, opts.Pipeline, so)
	}
	if err != nil {
		return nil, err
	}
	return &cdcSource{cs: cs}, nil
}

// ParsePosition reads a Position back into a resume token.
func ParsePosition(p cdc.Position) (bson.Raw, error) {
	b, err := hex.DecodeString(string(p))
	if err != nil {
		return nil, fmt.Errorf("mongo: position is not a resume token: %w", err)
	}
	if err := bson.Raw(b).Validate(); err != nil {
		return nil, fmt.Errorf("mongo: position is not a resume token: %w", err)
	}
	return b, nil
}

// PositionOf is the Position of a resume token.
func PositionOf(token bson.Raw) cdc.Position { return cdc.Position(hex.EncodeToString(token)) }

type cdcSource struct {
	cs          *ChangeStream
	invalidated bool
	closed      bool
}

func (s *cdcSource) Next(ctx context.Context) (cdc.Change, error) {
	for {
		if s.closed {
			return cdc.Change{}, cdc.ErrClosed
		}
		if s.invalidated {
			return cdc.Change{}, ErrInvalidated
		}
		if !s.cs.Next(ctx) {
			if err := s.cs.Err(); err != nil {
				return cdc.Change{}, err
			}
			return cdc.Change{}, cdc.ErrClosed
		}
		var ev ChangeEvent
		if err := s.cs.Decode(&ev); err != nil {
			return cdc.Change{}, err
		}
		ch, skip, err := toChange(&ev)
		if err != nil {
			return cdc.Change{}, err
		}
		if ev.OperationType == "invalidate" {
			s.invalidated = true
		}
		if skip {
			continue
		}
		ch.Position = PositionOf(ev.ID)
		return ch, nil
	}
}

func (s *cdcSource) Close(ctx context.Context) error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.cs.Close(ctx)
}

func toMap(r bson.Raw) (map[string]any, error) {
	if len(r) == 0 {
		return nil, nil
	}
	var m map[string]any
	err := bson.Unmarshal(r, &m)
	return m, err
}

// toChange maps an event to a cdc.Change; skip is an event with no change
// in it (invalidate).
func toChange(ev *ChangeEvent) (cdc.Change, bool, error) {
	ch := cdc.Change{Table: cdc.Table{Database: ev.NS.DB, Table: ev.NS.Coll}, Committed: ev.WallTime}
	if ch.Committed.IsZero() && ev.ClusterTime.T != 0 {
		ch.Committed = bson.DateTime(int64(ev.ClusterTime.T) * 1000).Time()
	}
	if ev.TxnNumber != nil {
		ch.TxID = strconv.FormatInt(*ev.TxnNumber, 10)
		if id := ev.LSID.Lookup("id"); !id.IsZero() {
			if _, data, ok := id.Binary(); ok {
				ch.TxID = hex.EncodeToString(data) + ":" + ch.TxID
			}
		}
	}
	var err error
	if ch.Key, err = toMap(ev.DocumentKey); err != nil {
		return ch, false, err
	}
	if ch.Before, err = toMap(ev.FullDocumentBeforeChange); err != nil {
		return ch, false, err
	}
	switch ev.OperationType {
	case "insert":
		ch.Op = cdc.Insert
		ch.After, err = toMap(ev.FullDocument)
	case "update":
		ch.Op = cdc.Update
		if len(ev.FullDocument) > 0 {
			ch.After, err = toMap(ev.FullDocument)
		} else if ev.UpdateDescription != nil {
			ch.After, err = toMap(ev.UpdateDescription.UpdatedFields)
		}
		if ev.UpdateDescription != nil {
			ch.Removed = ev.UpdateDescription.RemovedFields
		}
	case "replace":
		ch.Op = cdc.Replace
		ch.After, err = toMap(ev.FullDocument)
	case "delete":
		ch.Op = cdc.Delete
	case "invalidate":
		return ch, true, nil
	default:
		// drop, rename, dropDatabase, and with expanded events create,
		// createIndexes, dropIndexes, modify, shardCollection…
		ch.Op = cdc.DDL
		ch.Statement = ev.OperationType
		if ev.To != nil {
			ch.Statement += " to " + ev.To.DB + "." + ev.To.Coll
		}
		if len(ev.OperationDescription) > 0 {
			ch.Statement += " " + ev.OperationDescription.String()
		}
	}
	return ch, false, err
}
