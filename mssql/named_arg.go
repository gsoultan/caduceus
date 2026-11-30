// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

// NamedArg is an argument by name, @name in the SQL, as sql.Named makes one
// for database/sql. Positional arguments are @p1, @p2 and so on, numbered by
// their place among all the arguments.
type NamedArg struct {
	Name  string
	Value any
}
