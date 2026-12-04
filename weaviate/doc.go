// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package weaviate is a client for the Weaviate vector database over its
// REST and GraphQL API, in pure Go, with no dependencies: the standard
// library only.
//
//	client, err := weaviate.Connect(ctx, "weaviate://api-key@localhost:8080")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
//	err = client.CreateClass(ctx, weaviate.Class{
//		Class:      "Article",
//		Vectorizer: "none",
//		Properties: []weaviate.Property{{Name: "title", DataType: []string{"text"}}},
//	})
//	_, err = client.BatchCreate(ctx, []weaviate.Object{
//		{Class: "Article", Properties: map[string]any{"title": "Go"}, Vector: embedding},
//	})
//	hits, err := client.Search(ctx, weaviate.GetRequest{
//		Class: "Article", Properties: []string{"title"}, Additional: []string{"distance"},
//		NearVector: &weaviate.NearVector{Vector: query}, Limit: 5,
//		Where: weaviate.Like("title", "G*"),
//	})
//
// Searches are written as GraphQL from a GetRequest, with names checked
// and values quoted, so that no value can change the query; GraphQL runs a
// query of your own. A request Weaviate refuses is an *Error with its HTTP
// status and messages.
package weaviate
