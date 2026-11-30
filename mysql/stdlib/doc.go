// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package stdlib is a database/sql driver over caduceus/mysql, registered as
// "caduceus-mysql":
//
//	import _ "github.com/gsoultan/caduceus/mysql/stdlib"
//
//	db, err := sql.Open("caduceus-mysql", "mysql://app:secret@db:3306/app")
//
// The connection string is anything mysql.ParseConfig reads, go-sql-driver's
// DSN form included. A statement with arguments is prepared once per
// connection and kept, so db.Query with arguments is one round trip, where
// go-sql-driver/mysql without interpolateParams takes two.
package stdlib
