// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

// Result is what Exec reports of a statement.
type Result struct {
	progress Progress
	// sent is how many rows a Batch sent, the count reported for an
	// asynchronous insert, which the server does not count.
	sent int64
}

// RowsAffected is how many rows the statement wrote, as the server reported:
// an INSERT's rows, which a statement that writes none, such as a SELECT or
// most DDL, reports as 0. A Batch the server took as an asynchronous insert
// (async_insert, the default since ClickHouse 25), for which it counts no
// rows, reports the rows it sent: with wait_for_async_insert, also the
// default, the server has inserted them by the time Send returns.
func (r Result) RowsAffected() int64 {
	if r.progress.WrittenRows > 0 {
		return int64(r.progress.WrittenRows)
	}
	if r.progress.InsertedRows == 0 && r.progress.AsyncInserts > 0 {
		return r.sent
	}
	return int64(r.progress.InsertedRows)
}

// Progress is everything the server reported of the statement as it ran.
func (r Result) Progress() Progress { return r.progress }
