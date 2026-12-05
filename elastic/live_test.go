// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package elastic

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// The live tests run against the cluster ELASTIC_URL names, such as
// http://elastic:secret@127.0.0.1:9200, Elasticsearch or OpenSearch, and are
// skipped without it.
func liveClient(t *testing.T) *Client {
	t.Helper()
	u := os.Getenv("ELASTIC_URL")
	if u == "" {
		t.Skip("ELASTIC_URL not set")
	}
	c, err := Connect(t.Context(), u)
	if err != nil {
		t.Fatalf("Connect = %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func liveIndex(t *testing.T, c *Client, body any) string {
	t.Helper()
	name := "caduceus-" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-")) + "-" + fmt.Sprint(time.Now().UnixNano())
	if err := c.CreateIndex(t.Context(), name, body); err != nil {
		t.Fatalf("CreateIndex = %v", err)
	}
	t.Cleanup(func() { _ = c.DeleteIndex(context.Background(), name) })
	return name
}

type book struct {
	Title string  `json:"title"`
	Year  int     `json:"year"`
	Price float64 `json:"price"`
}

func TestLiveDocuments(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	info, err := c.Info(ctx)
	if err != nil || info.Version == "" {
		t.Fatalf("Info = %+v, %v", info, err)
	}
	t.Logf("%s %s", info.Distribution, info.Version)
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	index := liveIndex(t, c, nil)
	if ok, err := c.IndexExists(ctx, index); !ok || err != nil {
		t.Fatalf("IndexExists = %v, %v", ok, err)
	}
	if ok, err := c.IndexExists(ctx, index+"-missing"); ok || err != nil {
		t.Fatalf("IndexExists of a missing index = %v, %v", ok, err)
	}

	w, err := c.Index(ctx, index, "a/b c", book{Title: "Dune", Year: 1965}, RefreshDefault)
	if err != nil || w.Result != "created" || w.ID != "a/b c" {
		t.Fatalf("Index = %+v, %v", w, err)
	}
	if w, err = c.Index(ctx, index, "", map[string]any{"title": "untitled"}, RefreshDefault); err != nil || w.ID == "" {
		t.Fatalf("Index without an id = %+v, %v", w, err)
	}
	var got book
	if ok, err := c.Get(ctx, index, "a/b c", &got); !ok || err != nil || got.Title != "Dune" {
		t.Fatalf("Get = %v, %+v, %v", ok, got, err)
	}
	if ok, err := c.Get(ctx, index, "nope", &got); ok || err != nil {
		t.Fatalf("Get of a missing document = %v, %v", ok, err)
	}
	if _, err := c.Get(ctx, index+"-missing", "x", &got); !IsNotFound(err) {
		t.Fatalf("Get from a missing index = %v", err)
	}
	if _, err := c.Create(ctx, index, "a/b c", book{}, RefreshDefault); !IsConflict(err) {
		t.Fatalf("Create over an existing document = %v", err)
	}
	if w, err := c.Update(ctx, index, "a/b c", map[string]any{"price": 9.5}, false, RefreshDefault); err != nil || w.Version != 2 {
		t.Fatalf("Update = %+v, %v", w, err)
	}
	if _, err := c.Update(ctx, index, "new", book{Title: "Emma"}, true, RefreshNow); err != nil {
		t.Fatalf("upsert = %v", err)
	}
	c.Get(ctx, index, "a/b c", &got)
	if got.Price != 9.5 || got.Title != "Dune" {
		t.Errorf("after Update = %+v", got)
	}
	if _, err := c.Delete(ctx, index, "new", RefreshNow); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Delete(ctx, index, "new", RefreshNow); !IsNotFound(err) {
		t.Fatalf("Delete twice = %v", err)
	}
	var e *Error
	err = c.Do(ctx, "POST", "/"+index+"/_search", nil, `{"query": {"bogus": {}}}`, nil)
	if !errors.As(err, &e) || e.Status != 400 || e.Type == "" {
		t.Fatalf("a bad query = %v", err)
	}
}

func TestLiveSearchAndBulk(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	index := liveIndex(t, c, map[string]any{"mappings": map[string]any{"properties": map[string]any{
		"title": map[string]any{"type": "text"}, "year": map[string]any{"type": "integer"}, "price": map[string]any{"type": "double"},
	}}})
	b := c.Bulk()
	for i := range 250 {
		b.Index(index, fmt.Sprint(i), book{Title: fmt.Sprintf("book %d", i), Year: 1900 + i, Price: float64(i) / 2})
	}
	b.Create(index, "0", book{}) // fails: it is there
	b.Delete(index, "249")
	b.Update(index, "1", map[string]any{"price": 100.0})
	if b.Len() != 253 {
		t.Fatalf("Len = %d", b.Len())
	}
	res, err := b.Do(ctx, RefreshNow)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Errors || len(res.Items) != 253 || len(res.Failed()) != 1 || res.Failed()[0].Status != 409 || res.Failed()[0].Error.Type == "" {
		t.Fatalf("bulk: errors %v, %d items, failed %+v", res.Errors, len(res.Items), res.Failed())
	}
	if b.Len() != 0 || b.Size() != 0 {
		t.Error("Do did not reset the Bulk")
	}
	if res, err := b.Index(index, "x", func() {}).Do(ctx, RefreshDefault); err == nil || res != nil {
		t.Errorf("a document that cannot be encoded = %v", err)
	}

	n, err := c.Count(ctx, index, nil)
	if err != nil || n != 249 {
		t.Fatalf("Count = %d, %v", n, err)
	}
	if n, _ := c.Count(ctx, index, map[string]any{"range": map[string]any{"year": map[string]any{"gte": 2000}}}); n != 149 {
		t.Errorf("Count with a query = %d", n)
	}
	sr, err := c.Search(ctx, index, map[string]any{
		"query": map[string]any{"match": map[string]any{"title": "book"}},
		"sort":  []any{map[string]any{"year": "desc"}},
		"size":  3,
		"aggs":  map[string]any{"max_price": map[string]any{"max": map[string]any{"field": "price"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if sr.Hits.Total.Value != 249 || len(sr.Hits.Hits) != 3 {
		t.Fatalf("Search: total %+v, %d hits", sr.Hits.Total, len(sr.Hits.Hits))
	}
	var top book
	if err := sr.Hits.Hits[0].Decode(&top); err != nil || top.Year != 2148 {
		t.Errorf("top hit = %+v, %v", top, err)
	}
	if !strings.Contains(string(sr.Aggregations["max_price"]), "124") {
		t.Errorf("aggregation = %s", sr.Aggregations["max_price"])
	}

	scroll := c.NewScroll(index, map[string]any{"size": 40, "query": map[string]any{"match_all": map[string]any{}}}, time.Minute)
	seen := map[string]bool{}
	for scroll.Next(ctx) {
		seen[scroll.Hit().ID] = true
	}
	if err := scroll.Err(); err != nil || len(seen) != 249 || scroll.Total().Value != 249 {
		t.Fatalf("Scroll saw %d of %+v, %v", len(seen), scroll.Total(), err)
	}
	early := c.NewScroll(index, map[string]any{"size": 10}, 0)
	early.Next(ctx)
	if err := early.Close(ctx); err != nil {
		t.Errorf("closing a scroll early = %v", err)
	}
}

func TestLiveKNN(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	info, _ := c.Info(ctx)
	var mapping map[string]any
	if info.OpenSearch() {
		mapping = map[string]any{
			"settings": map[string]any{"index.knn": true},
			"mappings": map[string]any{"properties": map[string]any{
				"v":   map[string]any{"type": "knn_vector", "dimension": 3},
				"tag": map[string]any{"type": "keyword"},
			}},
		}
	} else {
		mapping = map[string]any{"mappings": map[string]any{"properties": map[string]any{
			"v":   map[string]any{"type": "dense_vector", "dims": 3, "index": true, "similarity": "l2_norm"},
			"tag": map[string]any{"type": "keyword"},
		}}}
	}
	index := liveIndex(t, c, mapping)
	b := c.Bulk()
	b.Index(index, "x", map[string]any{"v": []float32{1, 0, 0}, "tag": "a"})
	b.Index(index, "y", map[string]any{"v": []float32{0, 1, 0}, "tag": "b"})
	b.Index(index, "z", map[string]any{"v": []float32{0, 0, 1}, "tag": "a"})
	b.Index(index, "w", map[string]any{"v": []float32{0.9, 0.1, 0}, "tag": "b"})
	if res, err := b.Do(ctx, RefreshNow); err != nil || res.Errors {
		t.Fatalf("bulk = %+v, %v", res, err)
	}
	res, err := c.KNN(ctx, index, "v", []float32{1, 0.05, 0}, 2, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Hits.Hits) != 2 || res.Hits.Hits[0].ID != "x" || res.Hits.Hits[1].ID != "w" {
		t.Fatalf("nearest = %+v", res.Hits.Hits)
	}
	res, err = c.KNN(ctx, index, "v", []float32{1, 0.05, 0}, 1, 0, map[string]any{"term": map[string]any{"tag": "a"}})
	if err != nil || len(res.Hits.Hits) != 1 || res.Hits.Hits[0].ID != "x" {
		t.Fatalf("nearest tagged a = %+v, %v", res, err)
	}
}

func TestLiveSQL(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	index := liveIndex(t, c, map[string]any{"mappings": map[string]any{"properties": map[string]any{
		"title": map[string]any{"type": "keyword"}, "year": map[string]any{"type": "integer"},
	}}})
	b := c.Bulk()
	for i := range 25 {
		b.Index(index, fmt.Sprint(i), book{Title: fmt.Sprintf("t%02d", i), Year: 2000 + i})
	}
	if _, err := b.Do(ctx, RefreshNow); err != nil {
		t.Fatal(err)
	}
	quoted := `"` + index + `"`
	if info, _ := c.Info(ctx); info.OpenSearch() {
		quoted = "`" + index + "`"
	}
	rows, err := c.SQL(ctx, `SELECT title, year FROM `+quoted+` WHERE year >= 2005 ORDER BY year`, 7)
	if err != nil {
		t.Fatal(err)
	}
	if cols := rows.Columns(); len(cols) != 2 || cols[0].Name != "title" {
		t.Errorf("columns = %+v", cols)
	}
	var years []int
	for rows.Next(ctx) {
		var title string
		var year int
		if err := rows.Scan(&title, &year); err != nil {
			t.Fatal(err)
		}
		years = append(years, year)
	}
	if err := rows.Err(); err != nil || len(years) != 20 || years[0] != 2005 || years[19] != 2024 {
		t.Fatalf("years = %v, %v", years, err)
	}
	early, err := c.SQL(ctx, `SELECT title FROM `+quoted, 5)
	if err != nil {
		t.Fatal(err)
	}
	early.Next(ctx)
	if err := early.Close(ctx); err != nil {
		t.Errorf("closing early = %v", err)
	}
	if info, _ := c.Info(ctx); !info.OpenSearch() {
		rows, err := c.SQL(ctx, `SELECT COUNT(*) FROM `+quoted+` WHERE year > ?`, 0, 2020)
		if err != nil || !rows.Next(ctx) {
			t.Fatalf("with a parameter = %v", err)
		}
		var n int
		if err := rows.Scan(&n); err != nil || n != 4 {
			t.Errorf("count = %d, %v", n, err)
		}
	}
}

func TestLiveFailover(t *testing.T) {
	u := os.Getenv("ELASTIC_URL")
	if u == "" {
		t.Skip("ELASTIC_URL not set")
	}
	config, err := ParseConfig(u)
	if err != nil {
		t.Fatal(err)
	}
	// A node that refuses connections first, then the real one.
	config.Addresses = append([]string{"http://127.0.0.1:1"}, config.Addresses...)
	c, err := NewClient(*config)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for range 4 {
		if _, err := c.Info(t.Context()); err != nil {
			t.Fatalf("with a dead node first = %v", err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Ping(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Ping with a cancelled context = %v", err)
	}
}
