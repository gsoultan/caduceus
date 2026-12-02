// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

// Result is what Exec reports of a statement.
type Result struct {
	progress Progress
}

// RowsAffected is how many rows the statement wrote, as the server reported:
// an INSERT's rows, which a statement that writes none, such as a SELECT or
// most DDL, reports as 0.
func (r Result) RowsAffected() int64 {
	if r.progress.WrittenRows > 0 {
		return int64(r.progress.WrittenRows)
	}
	return int64(r.progress.InsertedRows)
}

// Progress is everything the server reported of the statement as it ran.
func (r Result) Progress() Progress { return r.progress }
