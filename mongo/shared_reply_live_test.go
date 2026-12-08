// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// Goroutines sharing one pooled connection each get their own document: a
// reply is not overwritten by the next one read on the connection, which
// goes back to the pool before the reply is decoded.
func TestLiveRepliesOnASharedConnectionStayApart(t *testing.T) {
	uri := os.Getenv("MONGO_URL")
	if uri == "" {
		t.Skip("MONGO_URL not set")
	}
	config, err := ParseConfig(uri)
	if err != nil {
		t.Fatal(err)
	}
	config.MaxPoolSize = 1
	c, err := ConnectConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Disconnect(context.Background()) })
	coll := liveCollection(t, c)
	value := func(i int) string { return fmt.Sprintf("value-%d-%0200d", i, i) }
	const n = 8
	for i := range n {
		if _, err := coll.InsertOne(t.Context(), bson.D{{Key: "_id", Value: int32(i)}, {Key: "v", Value: value(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for g := range n {
		wg.Go(func() {
			for range 500 {
				var d struct {
					ID int32  `bson:"_id"`
					V  string `bson:"v"`
				}
				if err := coll.FindOne(t.Context(), bson.D{{Key: "_id", Value: int32(g)}}).Decode(&d); err != nil {
					t.Error(err)
					return
				}
				if d.ID != int32(g) || d.V != value(g) {
					t.Errorf("asked for %d, got %d %.12q", g, d.ID, d.V)
					return
				}
			}
		})
	}
	wg.Wait()
}
