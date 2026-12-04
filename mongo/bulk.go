// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"errors"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// WriteModel is one statement of a BulkWrite: InsertOneModel,
// UpdateOneModel, UpdateManyModel, ReplaceOneModel, DeleteOneModel or
// DeleteManyModel.
type WriteModel interface{ writeModel() }

// InsertOneModel inserts Document.
type InsertOneModel struct{ Document any }

// UpdateOneModel updates the first document Filter matches.
type UpdateOneModel struct {
	Filter, Update any
	Options        UpdateOptions
}

// UpdateManyModel updates every document Filter matches.
type UpdateManyModel struct {
	Filter, Update any
	Options        UpdateOptions
}

// ReplaceOneModel replaces the first document Filter matches.
type ReplaceOneModel struct {
	Filter, Replacement any
	Options             UpdateOptions
}

// DeleteOneModel deletes the first document Filter matches.
type DeleteOneModel struct {
	Filter  any
	Options DeleteOptions
}

// DeleteManyModel deletes every document Filter matches.
type DeleteManyModel struct {
	Filter  any
	Options DeleteOptions
}

func (InsertOneModel) writeModel()  {}
func (UpdateOneModel) writeModel()  {}
func (UpdateManyModel) writeModel() {}
func (ReplaceOneModel) writeModel() {}
func (DeleteOneModel) writeModel()  {}
func (DeleteManyModel) writeModel() {}

// BulkWriteResult adds up what a BulkWrite did. UpsertedIDs and
// InsertedIDs are keyed by the model's index.
type BulkWriteResult struct {
	InsertedCount int64
	MatchedCount  int64
	ModifiedCount int64
	DeletedCount  int64
	UpsertedCount int64
	InsertedIDs   map[int]any
	UpsertedIDs   map[int]any
}

// BulkWriteOptions are BulkWrite's settings.
type BulkWriteOptions struct {
	// Ordered stops at the first failure; true when nil.
	Ordered                  *bool
	BypassDocumentValidation bool
	Comment                  any
	Let                      any
}

// BulkWrite runs models, consecutive models of one kind as one command. A
// failure is a WriteException whose indexes are the models'.
func (c *Collection) BulkWrite(ctx context.Context, models []WriteModel, opts ...BulkWriteOptions) (*BulkWriteResult, error) {
	if len(models) == 0 {
		return nil, ErrEmptySlice
	}
	var o BulkWriteOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	ordered := o.Ordered == nil || *o.Ordered
	res := &BulkWriteResult{InsertedIDs: map[int]any{}, UpsertedIDs: map[int]any{}}
	var we WriteException
	type group struct {
		kind      string
		start     int
		stmts     [][]byte
		retryable bool
	}
	kindOf := func(m WriteModel) string {
		switch m.(type) {
		case InsertOneModel, *InsertOneModel:
			return "insert"
		case DeleteOneModel, DeleteManyModel, *DeleteOneModel, *DeleteManyModel:
			return "delete"
		}
		return "update"
	}
	var groups []*group
	if ordered {
		for i, m := range models {
			k := kindOf(m)
			if len(groups) == 0 || groups[len(groups)-1].kind != k {
				groups = append(groups, &group{kind: k, start: i, retryable: true})
			}
		}
	} else {
		byKind := map[string]*group{}
		for i, m := range models {
			k := kindOf(m)
			if byKind[k] == nil {
				byKind[k] = &group{kind: k, start: i, retryable: true}
				groups = append(groups, byKind[k])
			}
		}
	}
	// indexes maps each group's statement to its model.
	indexes := map[*group][]int{}
	find := func(i int) *group {
		k := kindOf(models[i])
		if !ordered {
			for _, g := range groups {
				if g.kind == k {
					return g
				}
			}
		}
		var last *group
		for _, g := range groups {
			if g.start <= i {
				last = g
			}
		}
		return last
	}
	for i, m := range models {
		g := find(i)
		var b []byte
		var err error
		switch m := deref(m).(type) {
		case InsertOneModel:
			var raw bson.Raw
			if raw, err = toDoc(m.Document, false); err == nil {
				var id any
				raw, id, err = ensureID(raw)
				res.InsertedIDs[i] = id
				b = raw
			}
		case UpdateOneModel:
			b, err = bulkUpdate(m.Filter, m.Update, false, false, m.Options)
		case UpdateManyModel:
			b, err = bulkUpdate(m.Filter, m.Update, true, false, m.Options)
			g.retryable = false
		case ReplaceOneModel:
			b, err = bulkUpdate(m.Filter, m.Replacement, false, true, m.Options)
		case DeleteOneModel:
			b, err = bulkDelete(m.Filter, 1, m.Options)
		case DeleteManyModel:
			b, err = bulkDelete(m.Filter, 0, m.Options)
			g.retryable = false
		default:
			err = errors.New("mongo: unknown WriteModel")
		}
		if err != nil {
			return nil, err
		}
		g.stmts = append(g.stmts, b)
		indexes[g] = append(indexes[g], i)
	}
	for _, g := range groups {
		ident := map[string]string{"insert": "documents", "update": "updates", "delete": "deletes"}[g.kind]
		cmd := bson.D{{Key: g.kind, Value: c.name}, {Key: "ordered", Value: ordered}}
		if o.BypassDocumentValidation && g.kind != "delete" {
			cmd = append(cmd, bson.E{Key: "bypassDocumentValidation", Value: true})
		}
		if o.Comment != nil {
			cmd = append(cmd, bson.E{Key: "comment", Value: o.Comment})
		}
		if o.Let != nil && g.kind != "insert" {
			cmd = append(cmd, bson.E{Key: "let", Value: o.Let})
		}
		r, err := c.writeBatches(ctx, cmd, ident, g.stmts, ordered, g.retryable)
		if r != nil {
			switch g.kind {
			case "insert":
				res.InsertedCount += r.n
			case "delete":
				res.DeletedCount += r.n
			case "update":
				res.MatchedCount += r.nMatched
				res.ModifiedCount += r.nModified
				res.UpsertedCount += int64(len(r.upserted))
				for idx, id := range r.upserted {
					res.UpsertedIDs[indexes[g][idx]] = id
				}
			}
		}
		if err != nil {
			var bwe *WriteException
			if !errors.As(err, &bwe) {
				return res, err
			}
			for _, e := range bwe.WriteErrors {
				if e.Index < len(indexes[g]) {
					e.Index = indexes[g][e.Index]
				}
				we.WriteErrors = append(we.WriteErrors, e)
				if g.kind == "insert" {
					delete(res.InsertedIDs, e.Index)
				}
			}
			if bwe.WriteConcernError != nil {
				we.WriteConcernError = bwe.WriteConcernError
			}
			we.Labels = append(we.Labels, bwe.Labels...)
			if ordered && len(bwe.WriteErrors) > 0 {
				break
			}
		}
	}
	if we.WriteErrors != nil || we.WriteConcernError != nil {
		return res, &we
	}
	return res, nil
}

func deref(m WriteModel) WriteModel {
	switch p := m.(type) {
	case *InsertOneModel:
		return *p
	case *UpdateOneModel:
		return *p
	case *UpdateManyModel:
		return *p
	case *ReplaceOneModel:
		return *p
	case *DeleteOneModel:
		return *p
	case *DeleteManyModel:
		return *p
	}
	return m
}

func bulkUpdate(filter, update any, multi, replace bool, o UpdateOptions) ([]byte, error) {
	f, err := toDoc(filter, true)
	if err != nil {
		return nil, err
	}
	u, err := updateValue(update, replace)
	if err != nil {
		return nil, err
	}
	return updateStatement(f, u, multi, o)
}

func bulkDelete(filter any, limit int32, o DeleteOptions) ([]byte, error) {
	f, err := toDoc(filter, true)
	if err != nil {
		return nil, err
	}
	st := bson.D{{Key: "q", Value: f}, {Key: "limit", Value: limit}}
	if o.Collation != nil {
		st = append(st, bson.E{Key: "collation", Value: o.Collation})
	}
	if o.Hint != nil {
		st = append(st, bson.E{Key: "hint", Value: o.Hint})
	}
	return bson.Marshal(st)
}
