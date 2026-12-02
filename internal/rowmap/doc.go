// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package rowmap matches the columns of a result to the fields of a struct,
// for the RowToStruct functions of the mysql, mssql and clickhouse packages.
// It is package caduceus's struct mapping keyed on column names alone, so a
// driver whose columns are not wire.Fields shares it: the same db tags, the
// same flattening of embedded structs, the same shadowing, and the same
// bounded cache of layouts.
package rowmap
