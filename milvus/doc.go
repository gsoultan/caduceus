// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package milvus is a client for the Milvus vector database over its gRPC
// API, in pure Go, with no dependencies: the standard library only. gRPC
// goes over net/http's HTTP/2, and protobuf is written and read field by
// field, without generated code.
//
//	client, err := milvus.Connect(ctx, "milvus://root:Milvus@127.0.0.1:19530")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
//	err = client.CreateCollection(ctx, milvus.Schema{
//		Name: "docs",
//		Fields: []milvus.Field{
//			{Name: "id", Type: milvus.Int64, PrimaryKey: true},
//			{Name: "title", Type: milvus.VarChar, MaxLength: 200},
//			{Name: "embedding", Type: milvus.FloatVector, Dim: 384},
//		},
//	}, nil)
//	err = client.CreateIndex(ctx, "docs", "embedding", milvus.Index{Type: "HNSW", Metric: "COSINE"})
//	err = client.LoadCollection(ctx, "docs")
//	_, err = client.Insert(ctx, "docs", "",
//		milvus.Int64Column("id", ids),
//		milvus.VarCharColumn("title", titles),
//		milvus.FloatVectorColumn("embedding", embeddings))
//	hits, err := client.Search(ctx, "docs", milvus.Search{
//		Vectors: [][]float32{query}, Limit: 5, OutputFields: []string{"title"},
//		Filter: `title like "Go%"`,
//	})
//
// Data moves column by column, as Milvus has it; a Column's Values is a
// slice of the field's Go type. A call Milvus refuses is an *Error with its
// code and reason.
package milvus
