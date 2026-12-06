// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package gremlin is a client for Gremlin servers, such as JanusGraph,
// Apache TinkerPop's Gremlin Server and Amazon Neptune, written on the
// standard library alone, with a WebSocket client of its own.
//
// It sends Gremlin scripts with bindings and reads the results in GraphSON
// 3.0, streaming the server's batches:
//
//	client, err := gremlin.Open(ctx, "gremlin://localhost:8182/gremlin")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	people, err := client.Submit(ctx, "g.V().hasLabel('person').has('age', gt(min))",
//		map[string]any{"min": 30})
//
// Results decode to Go values: Vertex, Edge, VertexProperty, Property and
// Path for graph elements; int32, int64, float32 and float64 as the
// server types them; *big.Int and json.Number for the big numbers;
// time.Time for dates; []any for lists and sets; and map[any]any for maps.
//
// Servers with authentication on are answered with SASL PLAIN, from the
// connection string's user and password. For Amazon Neptune's IAM
// authentication, Config.Sign can sign the WebSocket upgrade. Bindings
// cannot use the names Gremlin reserves, such as id and label.
//
// Each pooled connection runs one request at a time. Cancelling the
// context closes the connection, since the protocol has no way to cancel
// a script; Config.EvaluationTimeout bounds scripts on the server.
package gremlin
