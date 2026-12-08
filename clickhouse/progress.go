// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import "time"

// Progress totals what the server reported of a query as it ran.
type Progress struct {
	ReadRows     uint64
	ReadBytes    uint64
	TotalRows    uint64
	WrittenRows  uint64
	WrittenBytes uint64
	// InsertedRows is what the server's profile events counted of the rows
	// an INSERT inserted.
	InsertedRows uint64
	// AsyncInserts is how many INSERTs the server took as asynchronous
	// inserts (async_insert, on by default since ClickHouse 25), whose rows
	// it reports in no counter.
	AsyncInserts uint64
	Elapsed      time.Duration
}
