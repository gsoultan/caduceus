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

func (e *Error) Error() string {
	return fmt.Sprintf("mssql: error %d, severity %d, state %d: %s", e.Number, e.Class, e.State, e.Message)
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
)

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
