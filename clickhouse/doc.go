// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package clickhouse is a ClickHouse driver written from the protocol up,
// the native TCP protocol, in pure Go, with no dependencies: the standard
// library only.
//
//	conn, err := clickhouse.Connect(ctx, "clickhouse://default:secret@db:9000/analytics")
//	if err != nil {
//		return err
//	}
//	defer conn.Close(ctx)
//
//	var hits uint64
//	err = conn.QueryRow(ctx, "SELECT count() FROM events WHERE site = ?", "shop").Scan(&hits)
//
// Arguments bind to ? placeholders, in order, or, given with Named, to
// {name:Type} parameters. The server binds them: a ? becomes a query
// parameter, its value sent apart from the SQL, except a number or a bool,
// which carries nothing but itself and goes in place as a literal.
//
// Results come in blocks, column by column, and a block is read whole before
// its rows are served, which Scan then decodes a value at a time: no row is
// built that the caller did not ask for. Rows are loaded the same way, a
// Batch of columns sent as blocks:
//
//	batch, err := conn.PrepareBatch(ctx, "INSERT INTO events (at, site)")
//	for _, e := range events {
//		batch.Append(e.At, e.Site)
//	}
//	_, err = batch.Send()
//
// A Conn is one connection and belongs to one goroutine at a time. Package
// clickhouse/stdlib is the database/sql driver over it, registered as
// "caduceus-clickhouse".
//
// A URL may name several hosts, tried in turn as connection_open_strategy
// says, and compress=lz4 compresses blocks both ways. WithQueryID and
// WithSettings put a query ID and settings on one query's context.
//
// ClickHouse keeps no log of changes; NewPollSource reads a table's new
// rows as a cdc.Source by polling past a cursor of columns that grow with
// every insert.
//
// Time zones named by columns, such as DateTime('Europe/Berlin'), are
// loaded with time.LoadLocation, which needs the system's zone database or
// an import of time/tzdata.
package clickhouse
