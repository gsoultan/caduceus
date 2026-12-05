// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package qdrant

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The live tests run against the server QDRANT_URL names, such as
// qdrant://127.0.0.1:6334?api_key=secret, and are skipped without it.
func liveClient(t *testing.T) *Client {
	t.Helper()
	u := os.Getenv("QDRANT_URL")
	if u == "" {
		t.Skip("QDRANT_URL not set")
	}
	c, err := Connect(t.Context(), u)
	if err != nil {
		t.Fatalf("Connect = %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func liveCollection(t *testing.T, c *Client, config CollectionConfig) string {
	t.Helper()
	config.Name = "caduceus_" + strings.ReplaceAll(t.Name(), "/", "_") + fmt.Sprint(time.Now().UnixNano())
	if err := c.CreateCollection(t.Context(), config); err != nil {
		t.Fatalf("CreateCollection = %v", err)
	}
	t.Cleanup(func() { _ = c.DeleteCollection(context.Background(), config.Name) })
	return config.Name
}

func TestLiveCollections(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	version, err := c.Health(ctx)
	if err != nil || version == "" {
		t.Fatalf("Health = %q, %v", version, err)
	}
	t.Logf("Qdrant %s", version)
	name := liveCollection(t, c, CollectionConfig{Vectors: &VectorParams{Size: 4, Distance: Cosine}})
	if ok, err := c.CollectionExists(ctx, name); !ok || err != nil {
		t.Fatalf("CollectionExists = %v, %v", ok, err)
	}
	if ok, err := c.CollectionExists(ctx, name+"_missing"); ok || err != nil {
		t.Fatalf("CollectionExists of a missing one = %v, %v", ok, err)
	}
	names, err := c.ListCollections(ctx)
	found := false
	for _, n := range names {
		found = found || n == name
	}
	if err != nil || !found {
		t.Fatalf("ListCollections = %v, %v", names, err)
	}
	info, err := c.Collection(ctx, name)
	if err != nil || info.Status != StatusGreen {
		t.Fatalf("Collection = %+v, %v", info, err)
	}
	if _, err := c.Collection(ctx, name+"_missing"); !IsNotFound(err) {
		t.Fatalf("a missing collection = %v", err)
	}
	if err := c.CreateCollection(ctx, CollectionConfig{Name: name, Vectors: &VectorParams{Size: 4, Distance: Cosine}}); err == nil {
		t.Fatal("created a collection twice")
	}
	var e *Error
	if err := c.Upsert(ctx, name, []Point{{ID: NumID(1), Vector: []float32{1, 2}}}, true); !errors.As(err, &e) || e.Code != CodeInvalidArgument {
		t.Fatalf("a vector of the wrong size = %v", err)
	}
}

func TestLivePoints(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	name := liveCollection(t, c, CollectionConfig{Vectors: &VectorParams{Size: 3, Distance: Euclid}})
	if err := c.CreateFieldIndex(ctx, name, "city", FieldKeyword); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateFieldIndex(ctx, name, "text", FieldText); err != nil {
		t.Fatal(err)
	}
	uuid := "5c56c793-69f3-4fbf-87e6-c4bf54c28c26"
	points := []Point{
		{ID: NumID(1), Vector: []float32{1, 0, 0}, Payload: map[string]any{"city": "Berlin", "pop": 3.6, "rank": 1, "tags": []string{"a", "b"}, "meta": map[string]any{"ok": true, "none": nil}, "text": "the quick brown fox"}},
		{ID: NumID(2), Vector: []float32{0, 1, 0}, Payload: map[string]any{"city": "Paris", "pop": 2.1, "rank": 2}},
		{ID: UUIDID(uuid), Vector: []float32{0, 0, 1}, Payload: map[string]any{"city": "Berlin", "pop": 0.5, "rank": 3, "text": "lazy dogs"}},
		{ID: NumID(4), Vector: []float32{0.9, 0.1, 0}, Payload: map[string]any{"city": "Rome", "rank": 4}},
	}
	if err := c.Upsert(ctx, name, points, true); err != nil {
		t.Fatal(err)
	}
	got, err := c.Get(ctx, name, []ID{NumID(1), UUIDID(uuid), NumID(99)}, true)
	if err != nil || len(got) != 2 {
		t.Fatalf("Get = %d, %v", len(got), err)
	}
	var one Point
	for _, p := range got {
		if p.ID.Num == 1 {
			one = p
		}
	}
	wantPayload := map[string]any{"city": "Berlin", "pop": 3.6, "rank": int64(1), "tags": []any{"a", "b"}, "meta": map[string]any{"ok": true, "none": nil}, "text": "the quick brown fox"}
	if !reflect.DeepEqual(one.Payload, wantPayload) || !reflect.DeepEqual(one.Vector, []float32{1, 0, 0}) {
		t.Errorf("point 1 = %#v", one)
	}

	hits, err := c.Search(ctx, name, Search{Vector: []float32{1, 0.05, 0}, Limit: 2, WithPayload: true})
	if err != nil || len(hits) != 2 || hits[0].ID.Num != 1 || hits[1].ID.Num != 4 || hits[0].Payload["city"] != "Berlin" {
		t.Fatalf("Search = %+v, %v", hits, err)
	}
	if hits[0].Score > hits[1].Score {
		t.Errorf("Euclid scores should rise with distance: %v, %v", hits[0].Score, hits[1].Score)
	}
	berlin := &Filter{Must: []Condition{Match("city", "Berlin")}}
	hits, err = c.Search(ctx, name, Search{Vector: []float32{0, 0.9, 0.1}, Limit: 5, Filter: berlin, WithVectors: true})
	if err != nil || len(hits) != 2 || hits[0].ID.UUID != uuid || hits[0].Vector == nil || hits[0].Payload != nil {
		t.Fatalf("filtered search = %+v, %v", hits, err)
	}
	for label, f := range map[string]struct {
		filter Filter
		want   uint64
	}{
		"range":      {Filter{Must: []Condition{Range("pop", Bounds{GTE: Float(1)})}}, 2},
		"any":        {Filter{Must: []Condition{MatchAny("city", "Paris", "Rome")}}, 2},
		"except":     {Filter{Must: []Condition{MatchExcept("city", "Paris")}}, 3},
		"int":        {Filter{Must: []Condition{Match("rank", 2)}}, 1},
		"ints":       {Filter{Must: []Condition{MatchAny[int]("rank", 1, 4)}}, 2},
		"text":       {Filter{Must: []Condition{MatchText("text", "fox")}}, 1},
		"id":         {Filter{Must: []Condition{HasID(NumID(2), UUIDID(uuid))}}, 2},
		"empty":      {Filter{Must: []Condition{IsEmpty("pop")}}, 1},
		"not":        {Filter{MustNot: []Condition{Match("city", "Berlin")}}, 2},
		"should":     {Filter{Should: []Condition{Match("city", "Rome"), Match("city", "Paris")}}, 2},
		"sub":        {Filter{Must: []Condition{Sub(Filter{Should: []Condition{Match("rank", 1), Match("rank", 2)}}), Match("city", "Berlin")}}, 1},
		"null field": {Filter{Must: []Condition{IsNull("meta.none")}}, 1},
	} {
		n, err := c.Count(ctx, name, &f.filter, true)
		if err != nil || n != f.want {
			t.Errorf("%s: Count = %d, %v; want %d", label, n, err, f.want)
		}
	}
	if _, err := c.Count(ctx, name, &Filter{Must: []Condition{Match("city", 1.5)}}, true); !errors.Is(err, ErrUnsupportedValue) {
		t.Errorf("Match on a float = %v", err)
	}

	var all []Point
	var offset *ID
	for range 10 {
		page, next, err := c.Scroll(ctx, name, nil, offset, 3, false)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, page...)
		if next == nil {
			break
		}
		offset = next
	}
	if len(all) != 4 {
		t.Fatalf("Scroll = %d points", len(all))
	}

	if err := c.SetPayload(ctx, name, []ID{NumID(2)}, map[string]any{"visited": true}, true); err != nil {
		t.Fatal(err)
	}
	if got, _ := c.Get(ctx, name, []ID{NumID(2)}, false); len(got) != 1 || got[0].Payload["visited"] != true || got[0].Payload["city"] != "Paris" {
		t.Errorf("after SetPayload = %+v", got)
	}
	if err := c.Delete(ctx, name, []ID{NumID(2)}, true); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteWhere(ctx, name, Filter{Must: []Condition{Match("city", "Rome")}}, true); err != nil {
		t.Fatal(err)
	}
	if n, _ := c.Count(ctx, name, nil, true); n != 2 {
		t.Errorf("after deletes = %d", n)
	}
}

func TestLiveNamedAndSparse(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	name := liveCollection(t, c, CollectionConfig{
		NamedVectors:  map[string]VectorParams{"image": {Size: 2, Distance: Dot}, "text": {Size: 3, Distance: Cosine}},
		SparseVectors: []string{"bm25"},
	})
	points := []Point{
		{ID: NumID(1), Vectors: map[string][]float32{"image": {1, 0}, "text": {0, 0, 1}}, SparseVectors: map[string]Sparse{"bm25": {Indices: []uint32{3, 100}, Values: []float32{0.5, 2}}}},
		{ID: NumID(2), Vectors: map[string][]float32{"image": {0, 1}, "text": {1, 0, 0}}},
	}
	if err := c.Upsert(ctx, name, points, true); err != nil {
		t.Fatal(err)
	}
	hits, err := c.Search(ctx, name, Search{Vector: []float32{1, 0, 0}, VectorName: "text", Limit: 1})
	if err != nil || len(hits) != 1 || hits[0].ID.Num != 2 {
		t.Fatalf("text search = %+v, %v", hits, err)
	}
	hits, err = c.Search(ctx, name, Search{Vector: []float32{1, 0}, VectorName: "image", Limit: 1, Exact: true})
	if err != nil || len(hits) != 1 || hits[0].ID.Num != 1 {
		t.Fatalf("image search = %+v, %v", hits, err)
	}
	got, err := c.Get(ctx, name, []ID{NumID(1)}, true)
	if err != nil || len(got) != 1 {
		t.Fatal(err)
	}
	p := got[0]
	if !reflect.DeepEqual(p.Vectors["text"], []float32{0, 0, 1}) || !reflect.DeepEqual(p.SparseVectors["bm25"], Sparse{Indices: []uint32{3, 100}, Values: []float32{0.5, 2}}) {
		t.Errorf("vectors = %+v / %+v", p.Vectors, p.SparseVectors)
	}
	if err := c.Upsert(ctx, name, []Point{{ID: NumID(3), Vector: []float32{1}, Vectors: map[string][]float32{"image": {1, 1}}}}, true); err == nil {
		t.Error("a point with both kinds of vector was written")
	}
}

func TestLiveAuthAndCancel(t *testing.T) {
	u := os.Getenv("QDRANT_URL")
	if u == "" {
		t.Skip("QDRANT_URL not set")
	}
	config, err := ParseConfig(u)
	if err != nil {
		t.Fatal(err)
	}
	if config.APIKey != "" {
		bad := *config
		bad.APIKey = "wrong"
		c, _ := NewClient(bad)
		defer c.Close()
		_, err := c.ListCollections(t.Context())
		var e *Error
		if !errors.As(err, &e) || (e.Code != CodeUnauthenticated && e.Code != CodePermissionDenied) {
			t.Errorf("a wrong API key = %v", err)
		}
		if strings.Contains(fmt.Sprint(err), config.APIKey) {
			t.Error("the error quotes the API key")
		}
	}
	c, _ := NewClient(*config)
	defer c.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Health(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("a cancelled call = %v", err)
	}
	dead, _ := NewClient(Config{Address: "127.0.0.1:1"})
	defer dead.Close()
	var e *Error
	if _, err := dead.Health(t.Context()); !errors.As(err, &e) || e.Code != CodeUnavailable {
		t.Errorf("no server = %v", err)
	}
}
