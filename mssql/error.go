// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"errors"
	"fmt"
	"strings"
)

// Error is an error the server reported. Classify it by Number, never by
// Message, which the server localises.
type Error struct {
	Number     int32
	State      byte
	Class      byte
	Message    string
	ServerName string
	ProcName   string
	LineNo     int32
}

// Error says where the error came from as well as what it was: the server,
// and the procedure and line, when the server named them. A message relayed
// through another layer, such as a linked server or a foreign data wrapper,
// is otherwise hard to trace back to the instance that raised it.
func (e *Error) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "mssql: error %d, severity %d, state %d", e.Number, e.Class, e.State)
	if e.ServerName != "" {
		fmt.Fprintf(&b, ", server %s", e.ServerName)
	}
	if e.ProcName != "" {
		fmt.Fprintf(&b, ", procedure %s", e.ProcName)
	}
	if e.LineNo > 0 {
		fmt.Fprintf(&b, ", line %d", e.LineNo)
	}
	b.WriteString(": ")
	b.WriteString(e.Message)
	return b.String()
}

// Retryable reports whether the server ended the statement for a reason
// that passes, so that running the whole transaction again may succeed: a
// deadlock, a lock or snapshot conflict, or an Azure SQL database that is
// busy, failing over or throttling. The server has already rolled back
// what the transaction did when it reports one of these, except a lock
// timeout, which ends only the statement; Retrier rolls the rest back.
func (e *Error) Retryable() bool {
	_, ok := retryableNumbers[e.Number]
	return ok
}

// Error numbers a caller commonly branches on.
const (
	ErrNumDuplicateKey  int32 = 2627
	ErrNumUniqueIndex   int32 = 2601
	ErrNumDeadlock      int32 = 1205
	ErrNumLockTimeout   int32 = 1222
	ErrNumInvalidObject int32 = 208
	ErrNumLoginFailed   int32 = 18456
	ErrNumUnknownHandle int32 = 8179
	ErrNumForeignKey    int32 = 547

	// ErrNumSnapshotConflict is a snapshot isolation transaction that tried
	// to update a row another transaction changed after it began.
	ErrNumSnapshotConflict int32 = 3960
)

// retryableNumbers are the errors Retryable reports: the server ended the
// work because of what else was running, not because of the work itself.
var retryableNumbers = map[int32]struct{}{
	ErrNumDeadlock:         {}, // chosen as deadlock victim
	ErrNumLockTimeout:      {}, // lock request time out period exceeded
	ErrNumSnapshotConflict: {}, // snapshot isolation update conflict
	3961:                   {}, // snapshot isolation: object changed by DDL
	41301:                  {}, // memory-optimized: dependent transaction aborted
	41302:                  {}, // memory-optimized: update conflict
	41305:                  {}, // memory-optimized: repeatable read validation
	41325:                  {}, // memory-optimized: serializable validation
	41839:                  {}, // memory-optimized: too many dependencies
	40197:                  {}, // Azure: service error processing the request
	40501:                  {}, // Azure: service busy
	40613:                  {}, // Azure: database not currently available
	49918:                  {}, // Azure: not enough resources
	49919:                  {}, // Azure: too many create or update operations
	49920:                  {}, // Azure: too many operations in progress
	10928:                  {}, // Azure: resource limit reached
	10929:                  {}, // Azure: resource limit, minimum guarantee
	4221:                   {}, // readable secondary: login waiting on redo
}

// IsRetryable reports whether err holds a server error that Error.Retryable
// reports, anywhere in its tree: one of several errors of a reply, or one
// joined with ErrTxAborted.
func IsRetryable(err error) bool {
	found := false
	walk(err, func(e *Error) bool {
		found = e.Retryable()
		return !found
	})
	return found
}

// walk calls f on every *Error in err's tree, in order, while f returns
// true.
func walk(err error, f func(*Error) bool) bool {
	switch x := err.(type) {
	case nil:
		return true
	case *Error:
		return f(x)
	case interface{ Unwrap() []error }:
		for _, e := range x.Unwrap() {
			if !walk(e, f) {
				return false
			}
		}
		return true
	case interface{ Unwrap() error }:
		return walk(x.Unwrap(), f)
	}
	return true
}

var (
	// ErrConnBusy is returned by a call on a connection whose last result is
	// still open.
	ErrConnBusy = errors.New("mssql: connection busy: close the open rows first")
	// ErrClosed is returned by a call on a closed connection.
	ErrClosed = errors.New("mssql: connection closed")
	// ErrNoRows is returned by Row.Scan when the query returned no rows.
	ErrNoRows = errors.New("mssql: no rows in result set")
	// ErrTxDone is returned by a call on a transaction already committed or
	// rolled back.
	ErrTxDone = errors.New("mssql: transaction already committed or rolled back")
	// ErrInTransaction is returned by Begin on a connection that already has
	// a transaction open.
	ErrInTransaction = errors.New("mssql: a transaction is already open on the connection")
	// ErrTxAborted is returned by a call in a transaction the server ended on
	// its own, as an error under XACT_ABORT or a deadlock rolls one back.
	// Nothing of the transaction was kept; Commit returns it too, and
	// Rollback, which has nothing left to do, returns nil.
	ErrTxAborted = errors.New("mssql: the server rolled the transaction back")
	// ErrMalformed is returned when the server sends what the protocol does
	// not allow. The connection is closed.
	ErrMalformed = errors.New("mssql: malformed reply")

	// ErrCanceled ends a request that Cancel stopped. The connection, and
	// any transaction open on it, carry on.
	ErrCanceled = errors.New("mssql: the request was cancelled")
)

// joinErrors makes the errors of one reply one error, the first the one
// errors.As finds first.
func joinErrors(list []*Error) error {
	switch len(list) {
	case 0:
		return nil
	case 1:
		return list[0]
	}
	var msgs []string
	for _, e := range list[1:] {
		msgs = append(msgs, e.Message)
	}
	return &multiError{first: list[0], rest: list[1:], text: list[0].Error() + "; then: " + strings.Join(msgs, "; ")}
}

// multiError is several errors of one reply.
type multiError struct {
	first *Error
	rest  []*Error
	text  string
}

func (m *multiError) Error() string { return m.text }

func (m *multiError) Unwrap() []error {
	list := []error{m.first}
	for _, e := range m.rest {
		list = append(list, e)
	}
	return list
}
