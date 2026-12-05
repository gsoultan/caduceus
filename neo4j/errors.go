// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"errors"
	"strings"
)

var (
	// ErrClosed is a Conn, Pool, Result or transaction used after it was
	// closed or settled.
	ErrClosed = errors.New("neo4j: closed")
	// ErrBusy is a Conn asked to run a query while a result of another is
	// still open on it, or while a transaction is open on it and the query
	// is not run through that transaction.
	ErrBusy = errors.New("neo4j: the connection is busy with another result or transaction")
	// ErrProtocol is a server that broke the Bolt protocol: an unexpected
	// message, or one in the wrong state. The connection is closed.
	ErrProtocol = errors.New("neo4j: protocol violation")
	// ErrNoVersion is a server that speaks none of the Bolt versions this
	// driver does, 4.4 and 5.0 to 5.4.
	ErrNoVersion = errors.New("neo4j: the server speaks no Bolt version this driver does")
	// ErrInvalidConnString is a connection string that does not parse. It
	// never quotes the string, which may hold a password.
	ErrInvalidConnString = errors.New("neo4j: invalid connection string")
	// ErrNoRows is Single on a result with no records.
	ErrNoRows = errors.New("neo4j: no records")
	// ErrTooManyRows is Single on a result with more than one record.
	ErrTooManyRows = errors.New("neo4j: more than one record")
	// ErrNull is a NULL scanned into a destination that cannot hold one.
	ErrNull = errors.New("neo4j: NULL into a destination that cannot be nil")
)

// Error is a FAILURE the server sent: a Neo4j status code, such as
// Neo.ClientError.Statement.SyntaxError, and its message. GQLStatus is the
// GQL status code, from Bolt 5.7, where the server sends one.
type Error struct {
	Code      string
	Message   string
	GQLStatus string
}

func (e *Error) Error() string {
	return "neo4j: " + e.Code + ": " + e.Message
}

// Classification is the second part of the code: ClientError,
// ClientNotification, TransientError or DatabaseError.
func (e *Error) Classification() string {
	parts := strings.SplitN(e.Code, ".", 3)
	if len(parts) < 2 {
		return ""
	}
	return parts[1]
}

// Retryable reports whether running the transaction again may succeed: a
// transient error other than one the client asked for, such as a
// termination, or a cluster member that is not the leader.
func (e *Error) Retryable() bool {
	switch e.Code {
	case "Neo.TransientError.Transaction.Terminated", "Neo.TransientError.Transaction.LockClientStopped":
		return false
	case "Neo.ClientError.Cluster.NotALeader", "Neo.ClientError.General.ForbiddenOnReadOnlyDatabase":
		return true
	}
	return e.Classification() == "TransientError"
}

// authentication reports whether the error is the server refusing the
// credentials, which no retry fixes.
func (e *Error) authentication() bool {
	return strings.HasPrefix(e.Code, "Neo.ClientError.Security.")
}

// IsRetryable reports whether err is worth running a transaction again for:
// a retryable server error, or a connection that failed.
func IsRetryable(err error) bool {
	var e *Error
	if errors.As(err, &e) {
		return e.Retryable()
	}
	var c *ConnError
	return errors.As(err, &c)
}

// ConnError is a connection that failed: it could not be opened, or broke
// during an exchange. The connection is closed.
type ConnError struct {
	Address string
	Err     error
}

func (e *ConnError) Error() string {
	return "neo4j: connection to " + e.Address + ": " + e.Err.Error()
}

func (e *ConnError) Unwrap() error { return e.Err }
