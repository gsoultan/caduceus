// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import "errors"

var (
	// ErrConnBusy is returned by a call on a connection whose last result or
	// batch is still open.
	ErrConnBusy = errors.New("clickhouse: connection busy: close the open rows or batch first")
	// ErrClosed is returned by a call on a closed connection.
	ErrClosed = errors.New("clickhouse: connection closed")
	// ErrNoRows is returned by Row.Scan when the query returned no rows.
	ErrNoRows = errors.New("clickhouse: no rows in result set")
	// ErrMalformed is returned when the server sends what the protocol does
	// not allow. The connection is closed.
	ErrMalformed = errors.New("clickhouse: malformed reply")
	// ErrBatchDone is returned by a call on a batch already sent or aborted.
	ErrBatchDone = errors.New("clickhouse: batch already sent or aborted")
	// errNull is a NULL scanned into a type that cannot hold it.
	errNull = errors.New("NULL into a type that cannot hold it; scan into a pointer or a sql.Null type")
)
