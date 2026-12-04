// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

// Event is a decoded event: one of the *...Event types of this package.
// Decode returns an event it does not decode further as a *RawEvent.
type Event interface {
	Head() *Header
}

// ChecksumAlgorithm is how the server checksums each event.
type ChecksumAlgorithm byte

// Checksum algorithms.
const (
	ChecksumOff   ChecksumAlgorithm = 0
	ChecksumCRC32 ChecksumAlgorithm = 1
	// ChecksumUndefined is a server older than checksums, MySQL 5.6.1.
	ChecksumUndefined ChecksumAlgorithm = 255
)

// FormatDescriptionEvent opens every binary log file, and every stream: it
// says how the events after it are laid out.
type FormatDescriptionEvent struct {
	Header
	BinlogVersion   uint16
	ServerVersion   string
	CreateTimestamp uint32
	HeaderLength    byte
	// PostHeaderLengths is the length of each event type's fixed part, by
	// type code minus one.
	PostHeaderLengths []byte
	Checksum          ChecksumAlgorithm
}

// MariaDB reports whether the server that wrote the log is MariaDB.
func (e *FormatDescriptionEvent) MariaDB() bool { return containsFold(e.ServerVersion, "mariadb") }

// RotateEvent names the binary log file the events after it come from. The
// stream starts with one the server makes up, and has one wherever the server
// moved to a new file.
type RotateEvent struct {
	Header
	Position uint64
	File     string
}

// QueryEvent is a statement: DDL, the BEGIN and COMMIT around changes to a
// table that is not transactional, and, with binlog_format STATEMENT or MIXED,
// the changes themselves.
type QueryEvent struct {
	Header
	ThreadID  uint32
	ExecTime  uint32
	ErrorCode uint16
	// Schema is the default database the statement ran in, which an
	// unqualified table name in Query is in.
	Schema string
	Query  string
}

// XIDEvent commits a transaction on a transactional table.
type XIDEvent struct {
	Header
	XID uint64
}

// TableMapEvent describes a table the rows events after it change.
type TableMapEvent struct {
	Header
	Table *Table
}

// Op is the kind of row change.
type Op byte

// The row changes a rows event carries.
const (
	Insert Op = 'I'
	Update Op = 'U'
	Delete Op = 'D'
)

// String names the operation.
func (o Op) String() string {
	switch o {
	case Insert:
		return "INSERT"
	case Update:
		return "UPDATE"
	case Delete:
		return "DELETE"
	}
	return "UNKNOWN"
}

// RowsEvent is a batch of row changes to one table.
type RowsEvent struct {
	Header
	Op    Op
	Table *Table
	// Flags are the rows event's own: 0x0001 ends the statement.
	Flags uint16
	Rows  []Row
}

// Row is one changed row, a value per column of the table, by position.
//
// Before is nil for an insert and After for a delete. A column the row image
// left out (binlog_row_image MINIMAL or NOBLOB) holds Missing, which is not
// NULL: NULL is nil.
//
// Values, by column type: int64 for the integers, or uint64 where the table
// map says the column is unsigned; float32 and float64; string for DECIMAL, in
// its exact text; string for CHAR, VARCHAR and TEXT, []byte for BINARY,
// VARBINARY, BLOB and GEOMETRY; string for JSON, as JSON text; string for
// DATE, TIME, DATETIME and TIMESTAMP, in the server's text form, TIMESTAMP in
// UTC; int64 for YEAR; uint64 for BIT; and for ENUM and SET, the labels as a
// string when the stream names them (binlog_row_metadata FULL), and otherwise
// the index or bitmask as uint64. Strings and slices are the caller's.
type Row struct {
	Before, After []any
}

// Missing is the value of a column a row image left out.
var Missing = missing{}

type missing struct{}

func (missing) String() string { return "<missing>" }

// GTIDEvent is MySQL's: it opens a transaction and names it.
type GTIDEvent struct {
	Header
	// Flags bit 1 says the transaction may commit in parallel with others.
	Flags byte
	// SID is the server UUID and GNO the transaction's number on it.
	SID [16]byte
	GNO int64
	// LastCommitted and SequenceNumber are the logical clock a parallel
	// replica schedules by; zero before MySQL 5.7.
	LastCommitted, SequenceNumber int64
}

// GTID is the transaction's id in MySQL's text form, uuid:number.
func (e *GTIDEvent) GTID() string { return formatUUID(e.SID) + ":" + itoa(e.GNO) }

// PreviousGTIDsEvent follows the format description at the start of a MySQL
// binary log file: the transactions every earlier file holds.
type PreviousGTIDsEvent struct {
	Header
	Set *GTIDSet
}

// MariaDBGTIDEvent is MariaDB's: it opens an event group, a transaction or a
// statement, and names it.
type MariaDBGTIDEvent struct {
	Header
	GTID MariaDBGTID
	// Flags: 0x01 a group without BEGIN and COMMIT (DDL), 0x02 CommitID is
	// set, others for XA and parallel replication.
	Flags    byte
	CommitID uint64
}

// Standalone reports whether the group is one statement without BEGIN and
// COMMIT, such as DDL, which ends with its QueryEvent.
func (e *MariaDBGTIDEvent) Standalone() bool { return e.Flags&0x01 != 0 }

// MariaDBGTIDListEvent follows the format description at the start of a
// MariaDB binary log file: the last GTID of each replication domain before it.
type MariaDBGTIDListEvent struct {
	Header
	GTIDs []MariaDBGTID
}

// HeartbeatEvent is what the server sends a replica that is up to date, every
// heartbeat period, so that it can tell an idle server from a dead one.
type HeartbeatEvent struct {
	Header
	// File is the binary log file the server is at.
	File string
}

// RowsQueryEvent is the statement behind the rows events after it: MySQL's
// with binlog_rows_query_log_events on, MariaDB's ANNOTATE_ROWS with
// binlog_annotate_row_events.
type RowsQueryEvent struct {
	Header
	Query string
}

// RawEvent is an event Decode does not decode further. Data is the event after
// the common header, without the checksum, and is the caller's.
type RawEvent struct {
	Header
	Data []byte
}
