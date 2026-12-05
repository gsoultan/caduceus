// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package weaviate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// The live tests run against the server WEAVIATE_URL names, such as
// weaviate://key@127.0.0.1:8080, and are skipped without it.
func liveClient(t *testing.T) *Client {
	t.Helper()
	u := os.Getenv("WEAVIATE_URL")
	if u == "" {
		t.Skip("WEAVIATE_URL not set")
	}
	c, err := Connect(t.Context(), u)
	if err != nil {
		t.Fatalf("Connect = %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func liveClass(t *testing.T, c *Client, class Class) string {
	t.Helper()
	class.Class = fmt.Sprintf("Caduceus%s%d", strings.ReplaceAll(t.Name(), "/", "_"), time.Now().UnixNano())
	if err := c.CreateClass(t.Context(), class); err != nil {
		t.Fatalf("CreateClass = %v", err)
	}
	t.Cleanup(func() { _ = c.DeleteClass(context.Background(), class.Class) })
	return class.Class
}

var articleProps = []Property{
	{Name: "title", DataType: []string{"text"}},
	{Name: "views", DataType: []string{"int"}},
	{Name: "score", DataType: []string{"number"}},
	{Name: "draft", DataType: []string{"boolean"}},
	{Name: "tags", DataType: []string{"text[]"}},
	{Name: "published", DataType: []string{"date"}},
}

const (
	id1 = "00000000-0000-0000-0000-000000000001"
	id2 = "00000000-0000-0000-0000-000000000002"
	id3 = "00000000-0000-0000-0000-000000000003"
)

func TestLiveObjects(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	class := liveClass(t, c, Class{Vectorizer: "none", Properties: articleProps,
		VectorIndexConfig: map[string]any{"distance": "l2-squared"}})
	got, err := c.Class(ctx, class)
	if err != nil || len(got.Properties) != len(articleProps) || got.VectorIndexConfig["distance"] != "l2-squared" {
		t.Fatalf("Class = %+v, %v", got, err)
	}
	if ok, err := c.ClassExists(ctx, class); !ok || err != nil {
		t.Errorf("ClassExists = %v, %v", ok, err)
	}
	if ok, err := c.ClassExists(ctx, "CaduceusNoSuchClass"); ok || err != nil {
		t.Errorf("ClassExists(missing) = %v, %v", ok, err)
	}
	when := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	obj, err := c.Create(ctx, Object{Class: class, ID: id1, Properties: map[string]any{
		"title": "Go \"quoted\" {braces}", "views": 10, "score": 1.5, "draft": false,
		"tags": []string{"go", "db"}, "published": when.Format(time.RFC3339),
	}, Vector: []float32{1, 0, 0}})
	if err != nil || obj.ID != id1 {
		t.Fatalf("Create = %+v, %v", obj, err)
	}
	got1, err := c.Get(ctx, class, id1, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if got1.Properties["title"] != "Go \"quoted\" {braces}" || got1.Properties["views"] != json.Number("10") || len(got1.Vector) != 3 {
		t.Errorf("Get = %+v", got1)
	}
	if err := c.Merge(ctx, Object{Class: class, ID: id1, Properties: map[string]any{"views": 11}}); err != nil {
		t.Fatal(err)
	}
	got1, _ = c.Get(ctx, class, id1, "", false)
	if got1.Properties["views"] != json.Number("11") || got1.Properties["title"] == nil {
		t.Errorf("after Merge = %+v", got1.Properties)
	}
	if err := c.Replace(ctx, Object{Class: class, ID: id1, Properties: map[string]any{"title": "replaced"}, Vector: []float32{1, 0, 0}}); err != nil {
		t.Fatal(err)
	}
	got1, _ = c.Get(ctx, class, id1, "", false)
	if got1.Properties["views"] != nil || got1.Properties["title"] != "replaced" {
		t.Errorf("after Replace = %+v", got1.Properties)
	}
	if ok, err := c.Exists(ctx, class, id1, ""); !ok || err != nil {
		t.Errorf("Exists = %v, %v", ok, err)
	}
	if err := c.Delete(ctx, class, id1, ""); err != nil {
		t.Fatal(err)
	}
	if ok, err := c.Exists(ctx, class, id1, ""); ok || err != nil {
		t.Errorf("Exists after Delete = %v, %v", ok, err)
	}
	if _, err := c.Get(ctx, class, id1, "", false); !IsNotFound(err) {
		t.Errorf("Get after Delete: %v", err)
	}
	if err := c.AddProperty(ctx, class, Property{Name: "extra", DataType: []string{"text"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Create(ctx, Object{Class: class, Properties: map[string]any{"views": "not a number"}}); err == nil {
		t.Error("a wrong type was accepted")
	} else {
		var e *Error
		if !errors.As(err, &e) || e.Status != 422 || len(e.Messages) == 0 {
			t.Errorf("err = %#v", err)
		}
	}
}

func seed(t *testing.T, c *Client, class string) {
	t.Helper()
	ids, err := c.BatchCreate(t.Context(), []Object{
		{Class: class, ID: id1, Properties: map[string]any{"title": "golang databases", "views": 10, "score": 0.5, "draft": false, "tags": []string{"go", "db"}}, Vector: []float32{1, 0, 0}},
		{Class: class, ID: id2, Properties: map[string]any{"title": "rust systems", "views": 20, "score": 0.9, "draft": true, "tags": []string{"rust"}}, Vector: []float32{0, 1, 0}},
		{Class: class, ID: id3, Properties: map[string]any{"title": "go concurrency", "views": 30, "score": 0.1, "draft": false, "tags": []string{"go"}}, Vector: []float32{0.9, 0.1, 0}},
	})
	if err != nil || len(ids) != 3 || ids[1] != id2 {
		t.Fatalf("BatchCreate = %v, %v", ids, err)
	}
}

func TestLiveSearch(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	class := liveClass(t, c, Class{Vectorizer: "none", Properties: articleProps})
	seed(t, c, class)

	hits, err := c.Search(ctx, GetRequest{Class: class, Properties: []string{"title", "views"}, Additional: []string{"distance", "vector"},
		NearVector: &NearVector{Vector: []float32{1, 0, 0}}, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || hits[0].ID != id1 || hits[1].ID != id3 || hits[0].Properties["title"] != "golang databases" ||
		hits[0].Additional["distance"] != 0.0 || len(hits[0].Vector) != 3 {
		t.Fatalf("nearVector = %+v", hits)
	}
	hits, err = c.Search(ctx, GetRequest{Class: class, Properties: []string{"title"}, NearObject: &NearObject{ID: id2},
		Where: And(Eq("draft", false), Gte("views", 20)), Limit: 5})
	if err != nil || len(hits) != 1 || hits[0].ID != id3 {
		t.Fatalf("nearObject with where = %+v, %v", hits, err)
	}
	hits, err = c.Search(ctx, GetRequest{Class: class, Properties: []string{"title"}, Additional: []string{"score"},
		BM25: &BM25{Query: "go", Properties: []string{"title"}}, Limit: 5})
	if err != nil || len(hits) != 1 || hits[0].ID != id3 {
		t.Fatalf("bm25 = %+v, %v", hits, err)
	}
	alpha := 0.5
	hits, err = c.Search(ctx, GetRequest{Class: class, Properties: []string{"title"}, Additional: []string{"score"},
		Hybrid: &Hybrid{Query: "rust", Alpha: &alpha, Vector: []float32{0, 1, 0}}, Limit: 1})
	if err != nil || len(hits) != 1 || hits[0].ID != id2 {
		t.Fatalf("hybrid = %+v, %v", hits, err)
	}
	if _, ok := hits[0].Additional["score"].(float64); !ok {
		t.Errorf("score = %#v", hits[0].Additional["score"])
	}
	for name, w := range map[string]*Where{
		"like":         Like("title", "go*"),
		"contains any": ContainsAny("tags", []string{"rust", "db"}),
		"or":           Or(Eq("views", 10), Lt("score", 0.2)),
		"injection":    Eq("title", `x"}) { Get { Other } } #`),
	} {
		n, err := c.Count(ctx, class, w, "")
		want := map[string]int64{"like": 2, "contains any": 2, "or": 2, "injection": 0}[name]
		if err != nil || n != want {
			t.Errorf("%s: Count = %d, %v; want %d", name, n, err, want)
		}
	}
	if n, err := c.Count(ctx, class, nil, ""); err != nil || n != 3 {
		t.Errorf("Count = %d, %v", n, err)
	}
	page, err := c.Search(ctx, GetRequest{Class: class, After: id1, Limit: 10})
	if err != nil || len(page) != 2 || page[0].ID != id2 {
		t.Errorf("after = %+v, %v", page, err)
	}
	matched, failed, err := c.BatchDelete(ctx, class, Eq("draft", false), "", false)
	if err != nil || matched != 2 || failed != 0 {
		t.Fatalf("BatchDelete = %d, %d, %v", matched, failed, err)
	}
	if n, _ := c.Count(ctx, class, nil, ""); n != 1 {
		t.Errorf("after BatchDelete, %d left", n)
	}
	_, err = c.GraphQL(ctx, "{Get{NoSuchClass{title}}}", nil)
	var ge *GraphQLError
	if !errors.As(err, &ge) {
		t.Errorf("bad query: %v", err)
	}
}

func TestLiveBatchErrors(t *testing.T) {
	c := liveClient(t)
	class := liveClass(t, c, Class{Vectorizer: "none", Properties: articleProps})
	ids, err := c.BatchCreate(t.Context(), []Object{
		{Class: class, Properties: map[string]any{"title": "ok"}},
		{Class: class, Properties: map[string]any{"views": "not a number"}},
	})
	var be *BatchError
	if !errors.As(err, &be) || len(be.Failed) != 1 || be.Failed[1] == "" || len(ids) != 2 {
		t.Fatalf("BatchCreate = %v, %v", ids, err)
	}
	if n, _ := c.Count(t.Context(), class, nil, ""); n != 1 {
		t.Errorf("%d stored", n)
	}
}

func TestLiveNamedVectorsAndTenants(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	class := liveClass(t, c, Class{
		Properties: []Property{{Name: "title", DataType: []string{"text"}}},
		VectorConfig: map[string]VectorConfig{
			"a": {Vectorizer: map[string]any{"none": map[string]any{}}, VectorIndexType: "hnsw"},
			"b": {Vectorizer: map[string]any{"none": map[string]any{}}, VectorIndexType: "flat"},
		},
		MultiTenancyConfig: &MultiTenancyConfig{Enabled: true},
	})
	if err := c.AddTenants(ctx, class, Tenant{Name: "t1"}, Tenant{Name: "t2"}); err != nil {
		t.Fatal(err)
	}
	tenants, err := c.Tenants(ctx, class)
	if err != nil || len(tenants) != 2 {
		t.Fatalf("Tenants = %v, %v", tenants, err)
	}
	_, err = c.Create(ctx, Object{Class: class, ID: id1, Tenant: "t1", Properties: map[string]any{"title": "x"},
		Vectors: map[string][]float32{"a": {1, 0}, "b": {0, 1, 0}}})
	if err != nil {
		t.Fatal(err)
	}
	obj, err := c.Get(ctx, class, id1, "t1", true)
	if err != nil || len(obj.Vectors["b"]) != 3 {
		t.Fatalf("Get = %+v, %v", obj, err)
	}
	if _, err := c.Get(ctx, class, id1, "t2", false); !IsNotFound(err) {
		t.Errorf("other tenant: %v", err)
	}
	hits, err := c.Search(ctx, GetRequest{Class: class, Tenant: "t1", NearVector: &NearVector{Vector: []float32{0, 1, 0}, TargetVectors: []string{"b"}}, Limit: 1})
	if err != nil || len(hits) != 1 || hits[0].ID != id1 {
		t.Fatalf("named vector search = %+v, %v", hits, err)
	}
	if err := c.DeleteTenants(ctx, class, "t2"); err != nil {
		t.Fatal(err)
	}
}

func TestLiveAuth(t *testing.T) {
	c := liveClient(t)
	if c.config.APIKey == "" {
		t.Skip("WEAVIATE_URL has no API key")
	}
	config := c.config
	config.APIKey = "caduceus-wrong-key"
	bad, _ := NewClient(config)
	defer bad.Close()
	_, err := bad.Classes(t.Context())
	var e *Error
	if !errors.As(err, &e) || e.Status != 401 {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(err.Error(), config.APIKey) {
		t.Error("the error has the key")
	}
}
