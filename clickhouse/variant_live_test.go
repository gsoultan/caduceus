// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"reflect"
	"testing"
	"time"
)

// TestLiveVariantDynamicJSON inserts Variant, Dynamic and JSON columns with
// a batch and reads them back, and reads what the server computes of them.
func TestLiveVariantDynamicJSON(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	if s := c.Server(); s.Major < 25 || s.Major == 25 && s.Minor < 3 {
		t.Skip("Variant, Dynamic and JSON are experimental before 25.3")
	}
	exec(t, c, "DROP TABLE IF EXISTS caduceus_vdj")
	exec(t, c, `CREATE TABLE caduceus_vdj (
		id UInt32, v Variant(String, UInt64, Array(Int64)), d Dynamic, j JSON
	) ENGINE = MergeTree ORDER BY id`)
	batch, err := c.PrepareBatch(ctx, "INSERT INTO caduceus_vdj")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 4, 1, 2, 3, 400, time.UTC)
	rows := [][]any{
		{uint32(1), "text", int64(42), `{"a": 1, "b": {"c": "x"}}`},
		{uint32(2), uint64(7), "str", map[string]any{"list": []int{1, 2}}},
		{uint32(3), []int64{1, 2}, at, struct {
			Name string `json:"name"`
		}{"n"}},
		{uint32(4), nil, nil, nil},
		{uint32(5), uint64(8), 2.5, `{}`},
		{uint32(6), "x", true, `{"a": 2}`},
	}
	for _, r := range rows {
		if err := batch.Append(r...); err != nil {
			t.Fatalf("Append(%v) = %v", r, err)
		}
	}
	if err := batch.Append(uint32(7), 1.5, nil, nil); err == nil {
		t.Fatal("a Float64 went into Variant(String, UInt64, Array(Int64))")
	}
	if _, err := batch.Send(); err != nil {
		t.Fatal(err)
	}

	r, err := c.Query(ctx, "SELECT id, v, d, dynamicType(d), j, j.a FROM caduceus_vdj ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		v, d    any
		dt      string
		j       string
		ja      any
		jParsed map[string]any
	}
	var got []row
	for r.Next() {
		var id uint32
		var x row
		if err := r.Scan(&id, &x.v, &x.d, &x.dt, &x.j, &x.ja); err != nil {
			t.Fatal(err)
		}
		got = append(got, x)
	}
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 6 {
		t.Fatalf("%d rows", len(got))
	}
	wantV := []any{"text", uint64(7), []int64{1, 2}, nil, uint64(8), "x"}
	wantD := []any{int64(42), "str", at, nil, 2.5, true}
	wantDT := []string{"Int64", "String", "DateTime64(9)", "None", "Float64", "Bool"}
	for i := range got {
		if !reflect.DeepEqual(got[i].v, wantV[i]) {
			t.Errorf("row %d: v = %#v, want %#v", i+1, got[i].v, wantV[i])
		}
		if d, ok := got[i].d.(time.Time); ok {
			got[i].d = d.UTC()
		}
		if !reflect.DeepEqual(got[i].d, wantD[i]) || got[i].dt != wantDT[i] {
			t.Errorf("row %d: d = %#v (%s), want %#v (%s)", i+1, got[i].d, got[i].dt, wantD[i], wantDT[i])
		}
	}
	if got[0].j != `{"a":1,"b":{"c":"x"}}` || got[0].ja != int64(1) {
		t.Errorf("json: %s, j.a = %#v", got[0].j, got[0].ja)
	}
	if got[1].j != `{"list":[1,2]}` || got[2].j != `{"name":"n"}` || got[3].j != `{}` {
		t.Errorf("json: %s %s %s", got[1].j, got[2].j, got[3].j)
	}

	// JSON into a map or a struct.
	var m map[string]any
	var s struct {
		B struct{ C string } `json:"b"`
	}
	if err := c.QueryRow(ctx, "SELECT j, j FROM caduceus_vdj WHERE id = 1").Scan(&m, &s); err != nil || s.B.C != "x" || m["a"] != float64(1) {
		t.Errorf("JSON scanned: %v %+v %v", m, s, err)
	}

	// The SharedVariant, which holds the values past a Dynamic column's
	// limit, each with its type.
	var shared []any
	r, err = c.Query(ctx, `SELECT d FROM (SELECT arrayJoin([
		1::Int64::Dynamic, 'a'::Dynamic, [1, 2]::Array(UInt8)::Dynamic, map('k', 1)::Dynamic,
		(1, 'x')::Tuple(Int32, String)::Dynamic, toDecimal64(1.25, 2)::Dynamic, NULL::Dynamic])::Dynamic(max_types=1) AS d)`)
	if err != nil {
		t.Fatal(err)
	}
	for r.Next() {
		var v any
		if err := r.Scan(&v); err != nil {
			t.Fatal(err)
		}
		shared = append(shared, v)
	}
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	wantShared := []any{int64(1), "a", []any{uint8(1), uint8(2)}, map[any]any{"k": uint8(1)}, []any{int32(1), "x"}, "1.25", nil}
	if !reflect.DeepEqual(shared, wantShared) {
		t.Errorf("shared: %#v", shared)
	}

	// Variant and Dynamic as arguments.
	var back any
	if err := c.QueryRow(ctx, "SELECT ?::Variant(String, UInt64)", "s").Scan(&back); err != nil || back != "s" {
		t.Errorf("a Variant argument: %#v %v", back, err)
	}
}
