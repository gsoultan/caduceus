// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// IndexModel is an index to create: its keys, such as bson.D{{"email", 1}},
// and its options.
type IndexModel struct {
	Keys any
	// Name is made from the keys when empty, as the shell names it.
	Name               string
	Unique             bool
	Sparse             bool
	Hidden             bool
	ExpireAfter        *time.Duration
	PartialFilter      any
	Collation          any
	WildcardProjection any
	// Extra are any other index options, written as given.
	Extra bson.D
}

// Indexes returns the collection's index view.
func (c *Collection) Indexes() IndexView { return IndexView{c: c} }

// IndexView creates, lists and drops a collection's indexes.
type IndexView struct{ c *Collection }

// CreateOne creates one index and returns its name.
func (v IndexView) CreateOne(ctx context.Context, m IndexModel) (string, error) {
	names, err := v.CreateMany(ctx, []IndexModel{m})
	if err != nil {
		return "", err
	}
	return names[0], nil
}

// CreateMany creates indexes and returns their names.
func (v IndexView) CreateMany(ctx context.Context, models []IndexModel) ([]string, error) {
	if len(models) == 0 {
		return nil, ErrEmptySlice
	}
	specs := bson.A{}
	names := make([]string, len(models))
	for i, m := range models {
		if m.Keys == nil {
			return nil, errors.New("mongo: an index needs keys")
		}
		keys, err := toDoc(m.Keys, false)
		if err != nil {
			return nil, err
		}
		name := m.Name
		if name == "" {
			elems, err := keys.Elements()
			if err != nil {
				return nil, err
			}
			var parts []string
			for _, e := range elems {
				parts = append(parts, e.Key, strings.Trim(e.Value.String(), `"`))
			}
			name = strings.Join(parts, "_")
		}
		names[i] = name
		spec := bson.D{{Key: "key", Value: keys}, {Key: "name", Value: name}}
		add := func(k string, val any) { spec = append(spec, bson.E{Key: k, Value: val}) }
		if m.Unique {
			add("unique", true)
		}
		if m.Sparse {
			add("sparse", true)
		}
		if m.Hidden {
			add("hidden", true)
		}
		if m.ExpireAfter != nil {
			add("expireAfterSeconds", int32(*m.ExpireAfter/time.Second))
		}
		if m.PartialFilter != nil {
			add("partialFilterExpression", m.PartialFilter)
		}
		if m.Collation != nil {
			add("collation", m.Collation)
		}
		if m.WildcardProjection != nil {
			add("wildcardProjection", m.WildcardProjection)
		}
		spec = append(spec, m.Extra...)
		specs = append(specs, spec)
	}
	_, _, err := v.c.client().execute(ctx, sessionFrom(ctx), operation{db: v.c.db.name, cmd: bson.D{{Key: "createIndexes", Value: v.c.name}, {Key: "indexes", Value: specs}}, write: true, writeConcern: v.c.writeConcern})
	if err != nil {
		return nil, err
	}
	return names, nil
}

// List returns a cursor over the index specifications.
func (v IndexView) List(ctx context.Context) (*Cursor, error) {
	return v.c.cursor(ctx, bson.D{{Key: "listIndexes", Value: v.c.name}, {Key: "cursor", Value: bson.D{}}}, false)
}

// DropOne drops the index named name.
func (v IndexView) DropOne(ctx context.Context, name string) error {
	if name == "*" {
		return fmt.Errorf("mongo: use DropAll to drop every index")
	}
	return v.drop(ctx, name)
}

// DropAll drops every index but _id's.
func (v IndexView) DropAll(ctx context.Context) error { return v.drop(ctx, "*") }

func (v IndexView) drop(ctx context.Context, name string) error {
	_, _, err := v.c.client().execute(ctx, sessionFrom(ctx), operation{db: v.c.db.name, cmd: bson.D{{Key: "dropIndexes", Value: v.c.name}, {Key: "index", Value: name}}, write: true, writeConcern: v.c.writeConcern})
	return err
}
