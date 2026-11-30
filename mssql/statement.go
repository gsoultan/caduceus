// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

// statement is a statement prepared on the server, kept by its SQL.
type statement struct {
	sql string
	// decl is the parameter declaration it was prepared with, such as
	// "@p1 bigint,@p2 nvarchar(4000)": run with arguments of other types,
	// it is prepared again.
	decl   string
	handle int32

	// raw is the COLMETADATA the statement's result last had, and columns
	// what was read from it, which a result whose metadata is the same
	// byte for byte reuses.
	raw     []byte
	columns []Column

	prev, next *statement
}
