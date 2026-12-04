// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cdc

import "time"

// Op is what a Change did.
type Op uint8

// The operations a Change can carry.
const (
	// Insert added the row After.
	Insert Op = iota + 1
	// Update changed Before into After. Before is as much of the old row as
	// the source sends, which may be only its key, or nothing.
	Update
	// Delete removed the row Before, or the row whose key is Key.
	Delete
	// Replace swapped a whole document or row for After, as MongoDB's
	// replace does; Before as for Update.
	Replace
	// Truncate emptied the table.
	Truncate
	// DDL changed a table's definition, or dropped or renamed it; Statement
	// holds what the source reports of it.
	DDL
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
	case Replace:
		return "REPLACE"
	case Truncate:
		return "TRUNCATE"
	case DDL:
		return "DDL"
	}
	return "UNKNOWN"
}

// Table names what a change was made to. Schema is empty where the database
// has none (MySQL's database is Database), and for MongoDB Table is the
// collection.
type Table struct {
	Database string
	Schema   string
	Table    string
}

// Change is one change, read from any Source.
//
// Before, After and Key are maps from column, or top-level field, name to the
// value: nil for NULL, and otherwise the Go value the source decodes the
// type to, which its package documents. A column the source did not send,
// such as a TOASTed value PostgreSQL left out because it did not change, is
// absent from the map, which is not the same as NULL. The maps are the
// caller's.
type Change struct {
	Op    Op
	Table Table
	// Key identifies the row: the primary key or replica identity, or a
	// MongoDB document's _id (and shard key). It may be nil where the source
	// knows no key; Before then holds what there is.
	Key map[string]any
	// Before is the old row, where the source sends it.
	Before map[string]any
	// After is the new row, for Insert, Update and Replace. An Update from a
	// source that sends only what changed (MongoDB without full documents)
	// holds only the changed fields, with Removed naming the fields unset.
	After   map[string]any
	Removed []string
	// Statement is the DDL, or the source's description of it, for DDL.
	Statement string
	// TxID identifies the transaction the change was made in, as the source
	// names it; empty where it names none.
	TxID string
	// Committed is when the change, or its transaction, committed on the
	// server; zero where the source does not say.
	Committed time.Time
	// Position, when set, is where to resume to read on after this change:
	// every change up to and including this one has been delivered. A source
	// sets it only where resuming is exact, which for a transactional source
	// is the last change of each transaction.
	Position Position
}
