// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package neo4j is a driver for Neo4j and the other graph databases that
// speak Bolt, such as Memgraph, written from the protocol up, in pure Go,
// with no dependencies: the standard library only.
//
//	pool, err := neo4j.NewPool(ctx, "neo4j://neo4j:secret@db:7687")
//	if err != nil {
//		return err
//	}
//	defer pool.Close()
//
//	err = pool.ExecuteWrite(ctx, func(tx *neo4j.Tx) error {
//		_, err := tx.Run(ctx, "CREATE (:Person {name: $name})", map[string]any{"name": "Ada"})
//		return err
//	})
//
//	result, err := pool.Run(ctx, "MATCH (p:Person) RETURN p.name AS name", nil)
//	for result.Next(ctx) {
//		var name string
//		err = result.Scan(&name)
//	}
//	err = result.Close(ctx)
//
// It speaks Bolt 5.0 to 5.4 and 4.4, which cover Neo4j 4.4 and every later
// release, and Memgraph. Logins are basic (a user and password), bearer (a
// token) or none. Records are pulled FetchSize at a time as Next reaches
// the end of each batch; a result closed early has the server drop the rest.
// BEGIN goes out with a transaction's first query, so a transaction costs
// no round trip of its own. A FAILURE leaves the connection usable: it is
// reset at once and the error returned as an *Error with the server's code.
//
// Every value Bolt carries maps to a Go type: nodes, relationships and
// paths; the temporal types, zoned date-times as time.Time; durations;
// points. See Record for the list, and Record.Scan for the conversions.
//
// A connection goes to the one server its address names: a neo4j:// string
// sends its options as the routing context, for a server that routes on the
// client's behalf, but the driver keeps no routing table of its own.
package neo4j
