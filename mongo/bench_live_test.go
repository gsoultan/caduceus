// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"os"
	"testing"

	"github.com/gsoultan/caduceus/mongo/bson"
)

type benchDoc struct {
	ID     int32    `bson:"_id"`
	Name   string   `bson:"name"`
	Amount float64  `bson:"amount"`
	Tags   []string `bson:"tags"`
}

// benchCollection is a collection on MONGO_URL for the live benchmarks, or
// skips.
func benchCollection(b *testing.B) *Collection {
	uri := os.Getenv("MONGO_URL")
	if uri == "" {
		b.Skip("MONGO_URL not set")
	}
	c, err := Connect(b.Context(), uri)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { c.Disconnect(b.Context()) })
	return c.Database("bench").Collection("docs")
}

func BenchmarkLiveFindOne(b *testing.B) {
	coll := benchCollection(b)
	ctx := b.Context()
	coll.DeleteMany(ctx, bson.D{})
	coll.InsertOne(ctx, benchDoc{ID: 1, Name: "x", Amount: 1.5, Tags: []string{"a", "b"}})
	var d benchDoc
	b.ReportAllocs()
	for b.Loop() {
		if err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: int32(1)}}).Decode(&d); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLiveFind1000(b *testing.B) {
	coll := benchCollection(b)
	ctx := b.Context()
	coll.DeleteMany(ctx, bson.D{})
	docs := make([]any, 1000)
	for i := range docs {
		docs[i] = benchDoc{ID: int32(i), Name: "customer", Amount: 1.5, Tags: []string{"a", "b"}}
	}
	if _, err := coll.InsertMany(ctx, docs); err != nil {
		b.Fatal(err)
	}
	var d benchDoc
	b.ReportAllocs()
	for b.Loop() {
		cur, err := coll.Find(ctx, bson.D{})
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for cur.Next(ctx) {
			if err := cur.Decode(&d); err != nil {
				b.Fatal(err)
			}
			n++
		}
		cur.Close(ctx)
		if n != 1000 {
			b.Fatal(n)
		}
	}
}

func BenchmarkLiveInsertMany1000(b *testing.B) {
	coll := benchCollection(b)
	ctx := b.Context()
	docs := make([]any, 1000)
	b.ReportAllocs()
	k := int32(0)
	for b.Loop() {
		coll.DeleteMany(ctx, bson.D{})
		for i := range docs {
			k++
			docs[i] = benchDoc{ID: k, Name: "customer", Amount: 1.5, Tags: []string{"a", "b"}}
		}
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			b.Fatal(err)
		}
	}
}
