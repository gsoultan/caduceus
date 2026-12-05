// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package milvus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The live tests run against the server MILVUS_URL names, such as
// milvus://127.0.0.1:19530, and are skipped without it.
func liveClient(t *testing.T) *Client {
	t.Helper()
	u := os.Getenv("MILVUS_URL")
	if u == "" {
		t.Skip("MILVUS_URL not set")
	}
	c, err := Connect(t.Context(), u)
	if err != nil {
		t.Fatalf("Connect = %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func liveName(t *testing.T) string {
	return "caduceus_" + strings.ReplaceAll(t.Name(), "/", "_") + fmt.Sprint(time.Now().UnixNano())
}

func TestLiveCollections(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	name := liveName(t)
	schema := Schema{
		Name: name, Description: "test",
		Fields: []Field{
			{Name: "id", Type: VarChar, PrimaryKey: true, MaxLength: 64},
			{Name: "n", Type: Int32},
			{Name: "tags", Type: Array, ElementType: Int64, MaxCapacity: 8},
			{Name: "v", Type: FloatVector, Dim: 4},
		},
		EnableDynamicField: true,
	}
	if err := c.CreateCollection(ctx, schema, &CollectionOptions{Shards: 1, Consistency: Strong}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.DropCollection(context.Background(), name) })
	if has, err := c.HasCollection(ctx, name); err != nil || !has {
		t.Fatalf("HasCollection = %v, %v", has, err)
	}
	names, err := c.ListCollections(ctx)
	if err != nil || !contains(names, name) {
		t.Fatalf("ListCollections = %v, %v", names, err)
	}
	info, err := c.DescribeCollection(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if info.Consistency != Strong || info.Shards != 1 || !reflect.DeepEqual(info.Schema, &schema) {
		t.Errorf("DescribeCollection = %+v %+v", info, info.Schema)
	}
	if err := c.CreatePartition(ctx, name, "p1"); err != nil {
		t.Fatal(err)
	}
	if has, err := c.HasPartition(ctx, name, "p1"); err != nil || !has {
		t.Errorf("HasPartition = %v, %v", has, err)
	}
	if err := c.DropPartition(ctx, name, "p1"); err != nil {
		t.Fatal(err)
	}
	_, err = c.DescribeCollection(ctx, "caduceus_no_such_collection")
	if !IsNotFound(err) {
		t.Errorf("missing collection: %#v", err)
	}
	if has, err := c.HasCollection(ctx, "caduceus_no_such_collection"); err != nil || has {
		t.Errorf("HasCollection(missing) = %v, %v", has, err)
	}
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

func TestLiveInsertSearchQuery(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	name := liveName(t)
	err := c.CreateCollection(ctx, Schema{
		Name: name,
		Fields: []Field{
			{Name: "id", Type: Int64, PrimaryKey: true},
			{Name: "ok", Type: Bool},
			{Name: "f", Type: Float},
			{Name: "d", Type: Double},
			{Name: "s", Type: VarChar, MaxLength: 32},
			{Name: "j", Type: JSON},
			{Name: "tags", Type: Array, ElementType: VarChar, MaxCapacity: 4, MaxLength: 8},
			{Name: "v", Type: FloatVector, Dim: 3},
		},
		EnableDynamicField: true,
	}, &CollectionOptions{Consistency: Strong})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.DropCollection(context.Background(), name) })
	if err := c.CreateIndex(ctx, name, "v", Index{Type: "HNSW", Metric: "L2", Params: map[string]any{"M": 8, "efConstruction": 64}}); err != nil {
		t.Fatal(err)
	}
	idx, err := c.DescribeIndexes(ctx, name, "")
	if err != nil || len(idx) != 1 || idx[0].Field != "v" || idx[0].Params["index_type"] != "HNSW" {
		t.Fatalf("DescribeIndexes = %+v, %v", idx, err)
	}
	if err := c.LoadCollection(ctx, name); err != nil {
		t.Fatal(err)
	}
	res, err := c.Insert(ctx, name, "",
		Int64Column("id", []int64{1, 2, 3, -4}),
		BoolColumn("ok", []bool{true, false, true, false}),
		FloatColumn("f", []float32{1.5, 2.5, 3.5, -4.5}),
		DoubleColumn("d", []float64{0.1, 0.2, 0.3, 0.4}),
		VarCharColumn("s", []string{"a", "bé", "c", ""}),
		JSONColumn("j", [][]byte{[]byte(`{"k":1}`), []byte(`[1,2]`), []byte(`"x"`), []byte(`null`)}),
		Column{Name: "tags", Type: Array, Values: []any{}},
		FloatVectorColumn("v", [][]float32{{0, 0, 0}, {1, 1, 1}, {2, 2, 2}, {10, 10, 10}}),
		DynamicColumn([][]byte{[]byte(`{"extra":"e1"}`), []byte(`{}`), []byte(`{}`), []byte(`{}`)}),
	)
	if err == nil {
		t.Fatal("an Array column with no rows was accepted")
	}
	res, err = c.Insert(ctx, name, "",
		Int64Column("id", []int64{1, 2, 3, -4}),
		BoolColumn("ok", []bool{true, false, true, false}),
		FloatColumn("f", []float32{1.5, 2.5, 3.5, -4.5}),
		DoubleColumn("d", []float64{0.1, 0.2, 0.3, 0.4}),
		VarCharColumn("s", []string{"a", "bé", "c", ""}),
		JSONColumn("j", [][]byte{[]byte(`{"k":1}`), []byte(`[1,2]`), []byte(`"x"`), []byte(`null`)}),
		Column{Name: "tags", Type: Array, ElementType: VarChar, Values: []any{[]string{"x"}, []string{}, []string{"y", "z"}, []string{}}},
		FloatVectorColumn("v", [][]float32{{0, 0, 0}, {1, 1, 1}, {2, 2, 2}, {10, 10, 10}}),
		DynamicColumn([][]byte{[]byte(`{"extra":"e1"}`), []byte(`{}`), []byte(`{}`), []byte(`{}`)}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if res.Count != 4 || !reflect.DeepEqual(res.IDs.Int, []int64{1, 2, 3, -4}) {
		t.Errorf("Insert = %+v", res)
	}

	hits, err := c.Search(ctx, name, Search{
		Vectors: [][]float32{{0.9, 0.9, 0.9}, {9, 9, 9}}, Limit: 2, Params: map[string]any{"ef": 32},
		OutputFields: []string{"s", "f", "tags", "extra"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || len(hits[0]) != 2 || hits[0][0].ID != int64(2) || hits[1][0].ID != int64(-4) {
		t.Fatalf("hits = %+v", hits)
	}
	if f := hits[0][0].Fields; f["s"] != "bé" || f["f"] != float32(2.5) {
		t.Errorf("fields = %#v", f)
	}
	if f := hits[0][1].Fields; f["extra"] != nil && hits[0][1].ID != int64(1) {
		t.Errorf("fields = %#v", f)
	}

	hits, err = c.Search(ctx, name, Search{Vectors: [][]float32{{0, 0, 0}}, Limit: 10, Filter: `ok == false and s != ""`})
	if err != nil || len(hits[0]) != 1 || hits[0][0].ID != int64(2) {
		t.Fatalf("filtered = %+v, %v", hits, err)
	}

	rs, err := c.Query(ctx, name, Query{Filter: "id > 0", OutputFields: []string{"*"}})
	if err != nil {
		t.Fatal(err)
	}
	if rs.Len() != 3 {
		t.Fatalf("Query: %d rows", rs.Len())
	}
	byID := map[int64]map[string]any{}
	for i := range rs.Len() {
		row := rs.Row(i)
		byID[row["id"].(int64)] = row
	}
	r1 := byID[1]
	if r1["ok"] != true || r1["d"] != 0.1 || string(r1["j"].(json.RawMessage)) != `{"k":1}` || r1["extra"] != "e1" ||
		!reflect.DeepEqual(r1["tags"], []string{"x"}) || !reflect.DeepEqual(r1["v"], []float32{0, 0, 0}) {
		t.Errorf("row 1 = %#v", r1)
	}

	if _, err := c.Upsert(ctx, name, "",
		Int64Column("id", []int64{3}), BoolColumn("ok", []bool{false}), FloatColumn("f", []float32{9}),
		DoubleColumn("d", []float64{9}), VarCharColumn("s", []string{"up"}), JSONColumn("j", [][]byte{[]byte(`{}`)}),
		Column{Name: "tags", Type: Array, ElementType: VarChar, Values: []any{[]string{}}},
		FloatVectorColumn("v", [][]float32{{3, 3, 3}}), DynamicColumn([][]byte{[]byte(`{}`)})); err != nil {
		t.Fatal(err)
	}
	rs, err = c.Query(ctx, name, Query{Filter: "id == 3", OutputFields: []string{"s"}})
	if err != nil || rs.Len() != 1 || rs.Row(0)["s"] != "up" {
		t.Fatalf("after upsert: %+v, %v", rs, err)
	}
	n, err := c.Delete(ctx, name, "", "id in [1, 2]")
	if err != nil || n != 2 {
		t.Fatalf("Delete = %d, %v", n, err)
	}
	rs, err = c.Query(ctx, name, Query{OutputFields: []string{"count(*)"}})
	if err != nil || rs.Row(0)["count(*)"] != int64(2) {
		t.Fatalf("count = %#v, %v", rs, err)
	}
	if err := c.Flush(ctx, name); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Query(ctx, name, Query{Filter: "id >>> 1"}); err == nil {
		t.Error("a bad filter worked")
	}
	if err := c.ReleaseCollection(ctx, name); err != nil {
		t.Fatal(err)
	}
	if st, err := c.LoadState(ctx, name); err != nil || st != NotLoaded {
		t.Errorf("LoadState = %v, %v", st, err)
	}
}

func TestLiveSparse(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	name := liveName(t)
	err := c.CreateCollection(ctx, Schema{Name: name, Fields: []Field{
		{Name: "id", Type: VarChar, PrimaryKey: true, MaxLength: 8},
		{Name: "sv", Type: SparseFloatVector},
	}}, &CollectionOptions{Consistency: Strong})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.DropCollection(context.Background(), name) })
	if err := c.CreateIndex(ctx, name, "sv", Index{Type: "SPARSE_INVERTED_INDEX", Metric: "IP"}); err != nil {
		t.Fatal(err)
	}
	if err := c.LoadCollection(ctx, name); err != nil {
		t.Fatal(err)
	}
	_, err = c.Insert(ctx, name, "", VarCharColumn("id", []string{"a", "b"}), SparseVectorColumn("sv", []SparseVector{
		{Indices: []uint32{9, 1}, Values: []float32{0.5, 2}},
		{Indices: []uint32{100000}, Values: []float32{1}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	hits, err := c.Search(ctx, name, Search{Sparse: []SparseVector{{Indices: []uint32{1}, Values: []float32{1}}}, Limit: 5, OutputFields: []string{"sv"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits[0]) != 1 || hits[0][0].ID != "a" || hits[0][0].Score != 2 {
		t.Fatalf("hits = %+v", hits)
	}
	sv, _ := hits[0][0].Fields["sv"].(SparseVector)
	if !reflect.DeepEqual(sv, SparseVector{Indices: []uint32{1, 9}, Values: []float32{2, 0.5}}) {
		t.Errorf("sv = %#v", hits[0][0].Fields["sv"])
	}
	_, err = c.Insert(ctx, name, "", VarCharColumn("id", []string{"c"}), SparseVectorColumn("sv", []SparseVector{{Indices: []uint32{1, 1}, Values: []float32{1, 2}}}))
	if err == nil || !strings.Contains(err.Error(), "twice") {
		t.Errorf("duplicate index: %v", err)
	}
}

func TestLiveErrors(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	err := c.CreateCollection(ctx, Schema{Name: "bad name!", Fields: []Field{{Name: "id", Type: Int64, PrimaryKey: true}}}, nil)
	var e *Error
	if !errors.As(err, &e) || e.Code == 0 {
		t.Fatalf("err = %#v", err)
	}
	_, err = c.Search(ctx, "caduceus_no_such_collection", Search{Vectors: [][]float32{{1}}, Limit: 1})
	if !IsNotFound(err) {
		t.Errorf("search a missing collection: %#v", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.ListCollections(cctx); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
}

func TestLiveDatabases(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	db := fmt.Sprintf("caduceus_db_%d", time.Now().UnixNano())
	if err := c.CreateDatabase(ctx, db); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.DropDatabase(context.Background(), db) })
	dbs, err := c.ListDatabases(ctx)
	if err != nil || !contains(dbs, db) {
		t.Fatalf("ListDatabases = %v, %v", dbs, err)
	}
	config := c.config
	config.Database = db
	in, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	name := liveName(t)
	if err := in.CreateCollection(ctx, Schema{Name: name, Fields: []Field{{Name: "id", Type: Int64, PrimaryKey: true}, {Name: "v", Type: FloatVector, Dim: 2}}}, nil); err != nil {
		t.Fatal(err)
	}
	if has, _ := in.HasCollection(ctx, name); !has {
		t.Error("not in the database")
	}
	if has, _ := c.HasCollection(ctx, name); has {
		t.Error("in the default database")
	}
	if err := in.DropCollection(ctx, name); err != nil {
		t.Fatal(err)
	}
}

func TestLiveBadPassword(t *testing.T) {
	c := liveClient(t)
	if c.config.Password == "" {
		t.Skip("MILVUS_URL has no password")
	}
	config := c.config
	config.Password = "caduceus-wrong-password"
	bad, _ := NewClient(config)
	defer bad.Close()
	_, err := bad.ListCollections(t.Context())
	if err == nil {
		t.Fatal("a wrong password worked")
	}
	if strings.Contains(err.Error(), config.Password) {
		t.Errorf("the error has the password: %v", err)
	}
}
