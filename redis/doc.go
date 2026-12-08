// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package redis is a client for Redis and Redis Stack over RESP3, or RESP2
// for older servers, in pure Go, with no dependencies: the standard library
// only. It covers commands of every kind through Do, Pipeline and Batch,
// auto-pipelined connections shared by every goroutine, a connection pool,
// pub/sub, change data capture from streams and keyspace notifications as a
// cdc.Source, and Redis Stack's vector search.
//
//	client, err := redis.Open(ctx, "redis://default:secret@localhost:6379/0")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
//	err = client.CreateIndex(ctx, redis.IndexDef{
//		Name: "docs", Prefixes: []string{"doc:"},
//		Schema: []redis.SchemaField{
//			{Name: "title", Type: "TEXT"},
//			{Name: "embedding", Type: "VECTOR", Vector: &redis.VectorField{Dim: 384, Distance: "COSINE"}},
//		},
//	})
//	_, err = client.HSet(ctx, "doc:1", "title", "Go", "embedding", redis.VectorBytes(embedding))
//	hits, err := client.KNN(ctx, redis.KNN{
//		Index: "docs", Field: "embedding", Vector: query, K: 5, Return: []string{"title"},
//	})
//
// A context's deadline and cancellation reach the socket: a command they
// interrupt closes its connection, which may be mid-reply, and the pool
// opens another. Replies are bounded in size and depth.
package redis
