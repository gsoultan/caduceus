// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package mssql is a Microsoft SQL Server and Azure SQL driver written from
// the protocol up, TDS 7.4, in pure Go, with no dependencies: the standard
// library only.
//
//	conn, err := mssql.Connect(ctx, "sqlserver://app:secret@db:1433?database=shop")
//	if err != nil {
//		return err
//	}
//	defer conn.Close(ctx)
//
//	var name string
//	err = conn.QueryRow(ctx, "SELECT name FROM users WHERE id = @p1", 42).Scan(&name)
//
// Arguments are @p1, @p2 and so on, in order, or named with NamedArg. A
// statement without arguments goes as a SQL batch, one round trip. A
// statement with arguments is prepared on its first run with sp_prepexec,
// which runs it in the same round trip, and every later run is sp_execute on
// the handle: one round trip, the SQL text not sent again and not parsed
// again, the arguments bound by the server and never interpolated.
//
// A Conn is one connection and belongs to one goroutine at a time. Package
// mssql/stdlib is the database/sql driver over it, registered as
// "caduceus-sqlserver".
package mssql
