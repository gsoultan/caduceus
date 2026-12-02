// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package stdlib is a database/sql driver over package clickhouse,
// registered as "caduceus-clickhouse":
//
//	db, err := sql.Open("caduceus-clickhouse", "clickhouse://default:secret@db:9000/analytics")
//
// ClickHouse has no transactions. As clickhouse-go does, a transaction here
// is how database/sql loads rows in blocks: an INSERT prepared in one, such
// as "INSERT INTO events", takes a row on each Exec, and Commit sends them
// all in one block; Rollback abandons them.
//
//	tx, _ := db.Begin()
//	stmt, _ := tx.Prepare("INSERT INTO events (at, name)")
//	for _, e := range events {
//		stmt.Exec(e.At, e.Name)
//	}
//	err = tx.Commit()
package stdlib
