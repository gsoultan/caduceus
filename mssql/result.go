// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

// Result is what a statement reported: the rows it changed, summed over the
// statements of a batch.
type Result struct {
	RowsAffected int64
}
