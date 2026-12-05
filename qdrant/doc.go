// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package qdrant is a client for the Qdrant vector database over its gRPC
// API, in pure Go, with no dependencies: the standard library only. gRPC
// goes over net/http's HTTP/2, in plain text with prior knowledge or over
// TLS, and protobuf is written and read field by field, without generated
// code.
//
//	client, err := qdrant.Connect(ctx, "qdrant://127.0.0.1:6334?api_key=secret")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
//	err = client.CreateCollection(ctx, qdrant.CollectionConfig{
//		Name:    "docs",
//		Vectors: &qdrant.VectorParams{Size: 384, Distance: qdrant.Cosine},
//	})
//	err = client.Upsert(ctx, "docs", []qdrant.Point{
//		{ID: qdrant.NumID(1), Vector: embedding, Payload: map[string]any{"lang": "en"}},
//	}, true)
//	hits, err := client.Search(ctx, "docs", qdrant.Search{
//		Vector: query, Limit: 5, WithPayload: true,
//		Filter: &qdrant.Filter{Must: []qdrant.Condition{qdrant.Match("lang", "en")}},
//	})
//
// Collections with one vector, named vectors and sparse vectors; points
// with numeric or UUID ids and JSON-like payloads; search with filters,
// thresholds and HNSW parameters; scroll, count, delete by id or filter,
// payload updates and payload indexes. A call Qdrant refuses is an *Error
// with its gRPC status code.
package qdrant
