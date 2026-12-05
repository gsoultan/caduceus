// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package trino is a client for Trino and PrestoDB over their HTTP client
// protocol, in pure Go, with no dependencies: the standard library only.
//
//	client, err := trino.Connect(ctx, "trino://analyst@trino.example.com:8443/hive/sales")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
//	rows, err := client.Query(ctx, "SELECT region, sum(total) FROM orders WHERE day >= ? GROUP BY 1",
//		trino.Date{Year: 2026, Month: 1, Day: 1})
//	if err != nil {
//		return err
//	}
//	defer rows.Close()
//	for rows.Next() {
//		var region, total string
//		if err := rows.Scan(&region, &total); err != nil {
//			return err
//		}
//	}
//	return rows.Err()
//
// A query is posted to /v1/statement and its pages followed as Next needs
// them; closing the rows early, or cancelling the context, cancels the
// query on the coordinator. A busy coordinator's 502, 503 and 504 are
// retried, as the protocol asks. Arguments are sent through a prepared
// statement and EXECUTE ... USING, written as SQL literals.
//
// A Client is one session: what SET SESSION, USE, SET ROLE, PREPARE and
// START TRANSACTION change, the coordinator sends back, and the client sends
// with every later query. Use a client per session that must differ.
//
// Values come back typed (see Type.Convert): integers as int64, doubles as
// float64, decimals as strings that keep every digit, varbinary as []byte,
// dates and timestamps as time.Time, and arrays, maps and rows nested.
// A query that fails is an *Error with Trino's error name and code.
package trino
