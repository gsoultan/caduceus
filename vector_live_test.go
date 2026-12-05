// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"slices"
	"testing"

	"github.com/gsoultan/caduceus/codec"
)

// pgvector's vector, halfvec and sparsevec, in and out, through a query, a
// batch and COPY, and a nearest-neighbour search by each distance operator.
// It needs the extension installed on the server, as the pgvector image has.
func TestLivePgvector(t *testing.T) {
	conn := liveConn(t, Options{})
	ctx := t.Context()
	if _, err := conn.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS vector"); err != nil {
		t.Skip("no pgvector: ", err)
	}
	var supportsHalf bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'sparsevec')").Scan(&supportsHalf); err != nil {
		t.Fatal(err)
	}

	var v codec.Vector
	if err := conn.QueryRow(ctx, "SELECT $1::vector", codec.Vector{1, 2.5, -3}).Scan(&v); err != nil || !slices.Equal(v, codec.Vector{1, 2.5, -3}) {
		t.Fatalf("vector = %v, %v", v, err)
	}
	var text string
	if err := conn.QueryRow(ctx, "SELECT $1::vector::text", codec.Vector{0.1, 1e-7, 3e38}).Scan(&text); err != nil || text != "[0.1,1e-07,3e+38]" {
		t.Errorf("vector sent = %q, %v", text, err)
	}
	if err := conn.QueryRow(ctx, "SELECT NULL::vector").Scan(&v); err != nil || v != nil {
		t.Errorf("NULL vector = %v, %v", v, err)
	}

	table := liveTable(t, conn)
	if _, err := conn.Exec(ctx, "ALTER TABLE "+table+" ADD COLUMN embedding vector(3)"); err != nil {
		t.Fatal(err)
	}
	rows := [][]any{
		{1, "x", codec.Vector{1, 0, 0}},
		{2, "y", codec.Vector{0, 1, 0}},
		{3, "z", codec.Vector{0, 0, 1}},
	}
	if n, err := conn.CopyFrom(ctx, Identifier{table[1 : len(table)-1]}, []string{"id", "note", "embedding"}, CopyFromRows(rows)); err != nil || n != 3 {
		t.Fatalf("CopyFrom = %d, %v", n, err)
	}
	batch := &Batch{}
	batch.Queue("INSERT INTO "+table+" VALUES ($1, $2, $3)", 4, "w", codec.Vector{0.9, 0.1, 0})
	if err := batch.Run(ctx, conn); err != nil {
		t.Fatalf("batch = %v", err)
	}
	for _, op := range []string{"<->", "<#>", "<=>", "<+>"} {
		var ids []int
		r, err := conn.Query(ctx, "SELECT id FROM "+table+" ORDER BY embedding "+op+" $1 LIMIT 2", codec.Vector{1, 0.05, 0})
		if err != nil {
			t.Fatalf("%s: %v", op, err)
		}
		ids, err = CollectRows(r, RowTo[int])
		if err != nil || len(ids) != 2 || ids[0] != 1 || ids[1] != 4 {
			t.Errorf("nearest by %s = %v, %v", op, ids, err)
		}
	}
	var got []codec.Vector
	r, err := conn.Query(ctx, "SELECT embedding FROM "+table+" ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	if got, err = CollectRows(r, RowTo[codec.Vector]); err != nil || len(got) != 4 || !slices.Equal(got[3], codec.Vector{0.9, 0.1, 0}) {
		t.Errorf("embeddings = %v, %v", got, err)
	}
	if _, err := conn.Exec(ctx, "INSERT INTO "+table+" VALUES (5, 'bad', $1)", codec.Vector{1, 2}); err == nil {
		t.Error("a vector of the wrong dimension was stored")
	}

	if !supportsHalf {
		t.Log("pgvector before 0.7 has no halfvec or sparsevec")
		return
	}
	var h codec.HalfVector
	if err := conn.QueryRow(ctx, "SELECT $1::halfvec", codec.HalfVector{0.5, -2, 1.0009765625}).Scan(&h); err != nil || !slices.Equal(h, codec.HalfVector{0.5, -2, 1.0009765625}) {
		t.Errorf("halfvec = %v, %v", h, err)
	}
	sparse := codec.NewSparseVector([]float32{0, 1.5, 0, 0, -2})
	var back codec.SparseVector
	if err := conn.QueryRow(ctx, "SELECT $1::sparsevec", sparse).Scan(&back); err != nil || back.Dim != 5 || !slices.Equal(back.Dense(), []float32{0, 1.5, 0, 0, -2}) {
		t.Errorf("sparsevec = %+v, %v", back, err)
	}
	if err := conn.QueryRow(ctx, "SELECT $1::sparsevec::text", sparse).Scan(&text); err != nil || text != "{2:1.5,5:-2}/5" {
		t.Errorf("sparsevec sent = %q, %v", text, err)
	}
	var distance float64
	if err := conn.QueryRow(ctx, "SELECT $1::sparsevec <-> $2::sparsevec", sparse, codec.NewSparseVector([]float32{0, 1.5, 0, 0, 0})).Scan(&distance); err != nil || distance != 2 {
		t.Errorf("sparse distance = %v, %v", distance, err)
	}
}
