// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package mysql is a MySQL and MariaDB driver written from the protocol up, in
// pure Go, with no dependencies: the standard library only.
//
//	conn, err := mysql.Connect(ctx, "mysql://app:secret@db:3306/app")
//	if err != nil {
//		return err
//	}
//	defer conn.Close(ctx)
//
//	var name string
//	err = conn.QueryRow(ctx, "SELECT name FROM users WHERE id = ?", 42).Scan(&name)
//
// A statement without arguments goes over the text protocol, one round trip. A
// statement with arguments is prepared once per connection and kept, so every
// later run of it is one COM_STMT_EXECUTE: one round trip, the arguments bound
// by the server and never interpolated, and the rows in the binary protocol.
//
// A Conn is one connection and belongs to one goroutine at a time. Package
// mysql/stdlib is the database/sql driver over it, registered as
// "caduceus-mysql".
package mysql
