// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package druid is a client for Apache Druid over its HTTP API, in pure
// Go, with no dependencies: the standard library only.
//
//	client, err := druid.Connect(ctx, "druid://localhost:8888?sqlTimeZone=UTC")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
//	rows, err := client.Query(ctx, `SELECT channel, COUNT(*) FROM wikipedia
//		WHERE __time >= ? GROUP BY 1 ORDER BY 2 DESC LIMIT 5`, since)
//	if err != nil {
//		return err
//	}
//	defer rows.Close()
//	for rows.Next() {
//		var channel string
//		var n int64
//		if err := rows.Scan(&channel, &n); err != nil {
//			return err
//		}
//	}
//	return rows.Err()
//
// SQL results stream a row at a time, and Druid's closing blank line is
// checked, so results cut short are an error rather than fewer rows.
// Closing rows early, or cancelling the context, cancels the query on
// Druid. SubmitSQLTask and WaitTask run SQL-based ingestion; Native runs
// native JSON queries. A request Druid refuses is an *Error with its code,
// category and message.
package druid
