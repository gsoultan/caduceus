// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/cdc"
	"github.com/gsoultan/caduceus/mongo/bson"
)

// liveClient connects to MONGO_URL, which must be a replica set for the
// transaction and change stream tests, or skips.
func liveClient(t *testing.T) *Client {
	t.Helper()
	uri := os.Getenv("MONGO_URL")
	if uri == "" {
		t.Skip("MONGO_URL not set")
	}
	c, err := Connect(t.Context(), uri)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Disconnect(context.Background()) })
	if err := c.Ping(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	return c
}

func liveCollection(t *testing.T, c *Client) *Collection {
	t.Helper()
	coll := c.Database("caduceus_test").Collection(t.Name() + strconv.FormatInt(time.Now().UnixNano(), 36))
	t.Cleanup(func() { _ = coll.Drop(context.Background()) })
	return coll
}

type person struct {
	ID   bson.ObjectID `bson:"_id,omitempty"`
	Name string        `bson:"name"`
	Age  int           `bson:"age"`
}

func TestLiveCRUD(t *testing.T) {
	c := liveClient(t)
	coll := liveCollection(t, c)
	ctx := t.Context()

	ins, err := coll.InsertOne(ctx, person{Name: "ada", Age: 36})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ins.InsertedID.(bson.ObjectID); !ok {
		t.Fatalf("InsertedID = %T", ins.InsertedID)
	}
	var many []any
	for i := range 250 {
		many = append(many, bson.D{{Key: "name", Value: "p" + strconv.Itoa(i)}, {Key: "age", Value: i}})
	}
	if res, err := coll.InsertMany(ctx, many); err != nil || len(res.InsertedIDs) != 250 {
		t.Fatalf("InsertMany: %v", err)
	}
	var got person
	if err := coll.FindOne(ctx, bson.D{{Key: "name", Value: "ada"}}).Decode(&got); err != nil || got.Age != 36 {
		t.Fatalf("FindOne: %+v %v", got, err)
	}
	if err := coll.FindOne(ctx, bson.D{{Key: "name", Value: "nobody"}}).Err(); !errors.Is(err, ErrNoDocuments) {
		t.Fatalf("FindOne of nothing: %v", err)
	}
	// Small batches make the cursor call getMore.
	cur, err := coll.Find(ctx, bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: 100}}}}, FindOptions{BatchSize: 7, Sort: bson.D{{Key: "age", Value: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	var people []person
	if err := cur.All(ctx, &people); err != nil || len(people) != 150 || people[0].Age != 100 {
		t.Fatalf("Find: %d %v", len(people), err)
	}
	up, err := coll.UpdateMany(ctx, bson.D{{Key: "age", Value: bson.D{{Key: "$lt", Value: 10}}}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "age", Value: 1000}}}})
	if err != nil || up.MatchedCount != 10 || up.ModifiedCount != 10 {
		t.Fatalf("UpdateMany: %+v %v", up, err)
	}
	ups, err := coll.UpdateOne(ctx, bson.D{{Key: "name", Value: "new"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "age", Value: 1}}}}, UpdateOptions{Upsert: true})
	if err != nil || ups.UpsertedCount != 1 || ups.UpsertedID == nil {
		t.Fatalf("upsert: %+v %v", ups, err)
	}
	if _, err := coll.UpdateOne(ctx, bson.D{}, bson.D{{Key: "age", Value: 1}}); err == nil {
		t.Fatal("an update without operators was sent")
	}
	if n, err := coll.CountDocuments(ctx, bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: 1000}}}}); err != nil || n != 10 {
		t.Fatalf("CountDocuments = %d %v", n, err)
	}
	if n, err := coll.EstimatedDocumentCount(ctx); err != nil || n != 252 {
		t.Fatalf("EstimatedDocumentCount = %d %v", n, err)
	}
	var after person
	if err := coll.FindOneAndUpdate(ctx, bson.D{{Key: "name", Value: "ada"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "age", Value: 37}}}}, FindOneAndOptions{ReturnAfter: true}).Decode(&after); err != nil || after.Age != 37 {
		t.Fatalf("FindOneAndUpdate: %+v %v", after, err)
	}
	vals, err := coll.Distinct(ctx, "name", bson.D{{Key: "age", Value: bson.D{{Key: "$lt", Value: 13}}}})
	if err != nil || len(vals) != 4 { // p10, p11, p12 and the upserted "new"
		t.Fatalf("Distinct = %v %v", vals, err)
	}
	del, err := coll.DeleteMany(ctx, bson.D{{Key: "age", Value: bson.D{{Key: "$gte", Value: 200}}}})
	if err != nil || del.DeletedCount != 60 { // 200 to 249, and the ten raised past 1000
		t.Fatalf("DeleteMany = %+v %v", del, err)
	}
	agg, err := coll.Aggregate(ctx, bson.A{bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: nil}, {Key: "total", Value: bson.D{{Key: "$sum", Value: "$age"}}}}}}})
	if err != nil || !agg.Next(ctx) {
		t.Fatalf("Aggregate: %v", err)
	}
	agg.Close(ctx)
}

func TestLiveIndexesAndDuplicateKey(t *testing.T) {
	c := liveClient(t)
	coll := liveCollection(t, c)
	ctx := t.Context()
	name, err := coll.Indexes().CreateOne(ctx, IndexModel{Keys: bson.D{{Key: "email", Value: 1}}, Unique: true})
	if err != nil || name != "email_1" {
		t.Fatalf("CreateOne = %q %v", name, err)
	}
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "email", Value: "a@b"}}); err != nil {
		t.Fatal(err)
	}
	_, err = coll.InsertOne(ctx, bson.D{{Key: "email", Value: "a@b"}})
	if !IsDuplicateKeyError(err) {
		t.Fatalf("second insert: %v", err)
	}
	res, err := coll.BulkWrite(ctx, []WriteModel{
		InsertOneModel{Document: bson.D{{Key: "email", Value: "c@d"}}},
		InsertOneModel{Document: bson.D{{Key: "email", Value: "a@b"}}},
		InsertOneModel{Document: bson.D{{Key: "email", Value: "e@f"}}},
	}, BulkWriteOptions{Ordered: new(false)})
	var we *WriteException
	if !errors.As(err, &we) || len(we.WriteErrors) != 1 || we.WriteErrors[0].Index != 1 || res.InsertedCount != 2 {
		t.Fatalf("unordered bulk: %+v %v", res, err)
	}
	if err := coll.Indexes().DropOne(ctx, "email_1"); err != nil {
		t.Fatal(err)
	}
}

func TestLiveTransaction(t *testing.T) {
	c := liveClient(t)
	if c.Topology() == TopologySingle {
		t.Skip("needs a replica set")
	}
	coll := liveCollection(t, c)
	ctx := t.Context()
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: 0}}); err != nil {
		t.Fatal(err) // the collection must exist before the transaction
	}
	sess, err := c.StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.EndSession(ctx)
	sctx := NewSessionContext(ctx, sess)
	// Aborted: nothing stays.
	if err := sess.StartTransaction(); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.InsertOne(sctx, bson.D{{Key: "_id", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	if n, _ := coll.CountDocuments(ctx, nil); n != 1 {
		t.Fatalf("outside the transaction %d documents are seen", n)
	}
	if err := sess.AbortTransaction(ctx); err != nil {
		t.Fatal(err)
	}
	// Committed through WithTransaction.
	_, err = sess.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		if _, err := coll.InsertOne(sctx, bson.D{{Key: "_id", Value: 2}}); err != nil {
			return nil, err
		}
		return coll.InsertOne(sctx, bson.D{{Key: "_id", Value: 3}})
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := coll.CountDocuments(ctx, nil); n != 3 {
		t.Fatalf("after commit %d documents, want 3", n)
	}
}

func TestLiveChangeStreamAndCDC(t *testing.T) {
	c := liveClient(t)
	if c.Topology() == TopologySingle {
		t.Skip("needs a replica set")
	}
	coll := liveCollection(t, c)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := coll.Database().CreateCollection(ctx, coll.Name(), bson.D{{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: true}}}}); err != nil {
		t.Fatal(err)
	}
	src, err := c.NewCDCSource(ctx, CDCOptions{Database: "caduceus_test", Collection: coll.Name(), FullDocument: "updateLookup", FullDocumentBeforeChange: "whenAvailable"})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close(ctx)
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "v", Value: "a"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: "b"}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.DeleteOne(ctx, bson.D{{Key: "_id", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	var positions []string
	for i, want := range []string{"INSERT", "UPDATE", "DELETE"} {
		ch, err := src.Next(ctx)
		if err != nil {
			t.Fatalf("change %d: %v", i, err)
		}
		if ch.Op.String() != want || ch.Position == "" || ch.Key["_id"] != int64(1) {
			t.Fatalf("change %d = %+v, want %s", i, ch, want)
		}
		if want == "UPDATE" && (ch.After["v"] != "b" || ch.Before["v"] != "a") {
			t.Fatalf("update before %v after %v", ch.Before, ch.After)
		}
		positions = append(positions, string(ch.Position))
	}
	// Resuming after the insert replays the update and the delete.
	again, err := c.NewCDCSource(ctx, CDCOptions{Database: "caduceus_test", Collection: coll.Name(), Resume: cdcPosition(positions[0])})
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close(ctx)
	ch, err := again.Next(ctx)
	if err != nil || ch.Op.String() != "UPDATE" || ch.After["v"] != "b" || string(ch.Position) != positions[1] {
		t.Fatalf("resumed change = %+v %v", ch, err)
	}
}

func cdcPosition(s string) cdc.Position { return cdc.Position(s) }

// A change stream whose cursor the server loses resumes by itself, from
// the last event, without repeating or missing one.
func TestLiveChangeStreamResumesAfterKilledCursor(t *testing.T) {
	c := liveClient(t)
	if c.Topology() == TopologySingle {
		t.Skip("needs a replica set")
	}
	coll := liveCollection(t, c)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: 0}}); err != nil {
		t.Fatal(err)
	}
	cs, err := coll.Watch(ctx, nil, ChangeStreamOptions{MaxAwaitTime: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close(ctx)
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	if !cs.Next(ctx) {
		t.Fatal(cs.Err())
	}
	// Kill the cursor from another connection.
	if _, err := coll.Database().RunCommand(ctx, bson.D{{Key: "killCursors", Value: coll.Name()}, {Key: "cursors", Value: bson.A{cs.cursor.ID()}}}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: 2}}); err != nil {
		t.Fatal(err)
	}
	var ev ChangeEvent
	if !cs.Next(ctx) {
		t.Fatalf("after the cursor was killed: %v", cs.Err())
	}
	if err := cs.Decode(&ev); err != nil {
		t.Fatal(err)
	}
	if id, _ := ev.DocumentKey.Lookup("_id").Int(); id != 2 || ev.OperationType != "insert" {
		t.Fatalf("resumed at %s %s", ev.OperationType, ev.DocumentKey)
	}
}
