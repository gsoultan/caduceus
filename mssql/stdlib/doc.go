// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package stdlib is a database/sql driver over caduceus/mssql, registered as
// "caduceus-sqlserver":
//
//	import _ "github.com/gsoultan/caduceus/mssql/stdlib"
//
//	db, err := sql.Open("caduceus-sqlserver", "sqlserver://app:secret@db:1433?database=shop")
//
// The connection string is anything mssql.ParseConfig reads: go-mssqldb's
// URL or the ADO.NET form. Arguments are @p1, @p2 and so on, or sql.Named.
// A statement with arguments is prepared once per connection and kept, and
// run on its handle after that.
package stdlib
