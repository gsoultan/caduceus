// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import "errors"

var (
	// ErrConnBusy is returned by a call on a connection whose last result is
	// still open.
	ErrConnBusy = errors.New("mysql: connection busy: close the open rows first")
	// ErrClosed is returned by a call on a closed connection.
	ErrClosed = errors.New("mysql: connection closed")
	// ErrNoRows is returned by Row.Scan when the query returned no rows.
	ErrNoRows = errors.New("mysql: no rows in result set")
	// ErrTxDone is returned by a call on a transaction already committed or
	// rolled back.
	ErrTxDone = errors.New("mysql: transaction already committed or rolled back")
	// ErrLocalInfile is returned when the server asks for a LOAD DATA LOCAL
	// file, which this driver never sends.
	ErrLocalInfile = errors.New("mysql: LOAD DATA LOCAL INFILE is not supported")
	// ErrMalformed is returned when the server sends what the protocol does
	// not allow. The connection is closed.
	ErrMalformed = errors.New("mysql: malformed packet")
)
