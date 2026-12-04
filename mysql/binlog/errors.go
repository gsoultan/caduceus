// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import "errors"

// ErrMalformed is an event shorter or stranger than the format allows. A
// stream that produces one should be ended: a decoder that guessed would emit
// wrong rows.
var ErrMalformed = errors.New("caduceus/binlog: malformed binlog event")

// ErrChecksum is an event whose CRC32 does not match its bytes.
var ErrChecksum = errors.New("caduceus/binlog: event checksum mismatch")

// ErrUnknownTable is a rows event for a table no table map event described:
// the stream started inside a transaction, after its table maps.
var ErrUnknownTable = errors.New("caduceus/binlog: rows event for a table not mapped")

// ErrUnsupported is an event the Decoder knows but cannot decode: a
// compressed transaction payload (binlog_transaction_compression), a partial
// JSON update (binlog_row_value_options=PARTIAL_JSON), MariaDB's compressed
// events (log_bin_compress), or a column type older than MySQL 5.0. Turning
// the option off on the server is the way past it.
var ErrUnsupported = errors.New("caduceus/binlog: event not supported")

// ErrGTIDFormat is text that is not a GTID set: MySQL's
// "uuid:1-5:7,uuid:1-3" or MariaDB's "0-1-100,1-2-5".
var ErrGTIDFormat = errors.New("caduceus/binlog: malformed GTID set")
