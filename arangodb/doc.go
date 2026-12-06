// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package arangodb is a client for ArangoDB's HTTP API, written on the
// standard library alone: AQL queries with bind parameters and cursors
// fetched a batch at a time, documents, collections, databases and named
// graphs.
//
//	client, err := arangodb.Connect(ctx, "arangodb://root:secret@localhost:8529/shop")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	names, err := arangodb.All[string](ctx, client,
//		"FOR u IN users FILTER u.age >= @min RETURN u.name", map[string]any{"min": 21})
//
// The password goes with every request as basic authentication, never
// to another host on a redirect, and never into an error.
package arangodb
