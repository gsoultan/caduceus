// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// Database is a handle on one database; it holds no connection.
type Database struct {
	client       *Client
	name         string
	readPref     ReadPreference
	readConcern  ReadConcern
	writeConcern *WriteConcern
}

// Name is the database's name.
func (db *Database) Name() string { return db.name }

// Client is the client the handle belongs to.
func (db *Database) Client() *Client { return db.client }

// Collection returns a handle on a collection; nothing is sent.
func (db *Database) Collection(name string) *Collection {
	return &Collection{db: db, name: name, readPref: db.readPref, readConcern: db.readConcern, writeConcern: db.writeConcern}
}

// RunCommand runs cmd, a D (its name first) or a Raw, on the primary unless
// rp says otherwise, and returns the server's reply. A reply with ok: 0 is
// a CommandError. It is not retried.
func (db *Database) RunCommand(ctx context.Context, cmd any, rp *ReadPreference) (bson.Raw, error) {
	var d bson.D
	switch v := cmd.(type) {
	case bson.D:
		d = v
	default:
		b, err := bson.Marshal(cmd)
		if err != nil {
			return nil, err
		}
		if err := bson.Unmarshal(b, &d); err != nil {
			return nil, err
		}
	}
	if len(d) == 0 {
		return nil, ErrNilDocument
	}
	if rp == nil {
		rp = &ReadPreference{}
	}
	r, _, err := db.client.execute(ctx, sessionFrom(ctx), operation{db: db.name, cmd: d, readPref: rp})
	if r != nil {
		r = append(bson.Raw(nil), r...)
	}
	return r, err
}

// RunCommandCursor runs a command that returns a cursor, such as an
// aggregate on the database or listCollections.
func (db *Database) RunCommandCursor(ctx context.Context, cmd bson.D, rp *ReadPreference) (*Cursor, error) {
	if rp == nil {
		rp = &ReadPreference{}
	}
	sess, owns := sessionFrom(ctx), false
	if sess == nil {
		sess, owns = db.client.implicitSession(), true
	}
	r, srv, err := db.client.execute(ctx, sess, operation{db: db.name, cmd: cmd, readPref: rp})
	if err != nil {
		if owns {
			sess.endImplicit()
		}
		return nil, err
	}
	return newCursor(db.client, srv, sess, owns && sess != nil, r)
}

// Drop drops the database.
func (db *Database) Drop(ctx context.Context) error {
	_, _, err := db.client.execute(ctx, sessionFrom(ctx), operation{db: db.name, cmd: bson.D{{Key: "dropDatabase", Value: int32(1)}}, write: true, writeConcern: db.writeConcern})
	return err
}

// ListCollectionNames names the collections matching filter (nil for all).
func (db *Database) ListCollectionNames(ctx context.Context, filter any) ([]string, error) {
	cmd := bson.D{{Key: "listCollections", Value: int32(1)}, {Key: "nameOnly", Value: true}, {Key: "authorizedCollections", Value: true}}
	if filter != nil {
		cmd = append(cmd, bson.E{Key: "filter", Value: filter})
	}
	cur, err := db.RunCommandCursor(ctx, cmd, nil)
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var names []string
	for cur.Next(ctx) {
		if n, ok := cur.Current.Lookup("name").StringValue(); ok {
			names = append(names, n)
		}
	}
	return names, cur.Err()
}

// CreateCollectionOptions are createCollection's settings, written as given
// after the name: capped, size, max, validator, timeseries, changeStreamPreAndPostImages…
type CreateCollectionOptions = bson.D

// CreateCollection creates a collection explicitly, with options such as
// bson.D{{"capped", true}, {"size", 1 << 20}}.
func (db *Database) CreateCollection(ctx context.Context, name string, opts CreateCollectionOptions) error {
	cmd := append(bson.D{{Key: "create", Value: name}}, opts...)
	_, _, err := db.client.execute(ctx, sessionFrom(ctx), operation{db: db.name, cmd: cmd, write: true, writeConcern: db.writeConcern})
	return err
}
