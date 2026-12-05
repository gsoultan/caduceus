// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package nebula is a client for NebulaGraph's graph service (graphd),
// written on the standard library alone, over the framed Thrift binary
// protocol of the caduceus Thrift codec.
//
//	client, err := nebula.Open(ctx, "nebula://root:nebula@localhost:9669/social")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	rs, err := client.Execute(ctx,
//		"MATCH (p:person) WHERE p.person.age > $min RETURN p.person.name AS name",
//		map[string]any{"min": 30})
//
// Each pooled connection is one session, started in the connection
// string's space. A statement that moves its session to another space
// leaves that session out of the pool; use Client.WithConn for statements
// that depend on each other. A session the server dropped is replaced,
// and the statement, which never ran, sent again once.
//
// Results come whole, as NebulaGraph sends them, with values decoded to Go
// types: see Conn.Execute.
package nebula
