// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"encoding/hex"
	"errors"
	"fmt"
)

// The server's error codes.
const (
	ErrCodeServer          = 0x0000
	ErrCodeProtocol        = 0x000a
	ErrCodeCredentials     = 0x0100
	ErrCodeUnavailable     = 0x1000
	ErrCodeOverloaded      = 0x1001
	ErrCodeBootstrapping   = 0x1002
	ErrCodeTruncate        = 0x1003
	ErrCodeWriteTimeout    = 0x1100
	ErrCodeReadTimeout     = 0x1200
	ErrCodeReadFailure     = 0x1300
	ErrCodeFunctionFailure = 0x1400
	ErrCodeWriteFailure    = 0x1500
	ErrCodeCDCWriteFailure = 0x1600
	ErrCodeCASWriteUnknown = 0x1700
	ErrCodeSyntax          = 0x2000
	ErrCodeUnauthorized    = 0x2100
	ErrCodeInvalid         = 0x2200
	ErrCodeConfig          = 0x2300
	ErrCodeAlreadyExists   = 0x2400
	ErrCodeUnprepared      = 0x2500
)

// Error is an error the server returned.
type Error struct {
	Code    int32
	Message string
	// Consistency, Received and BlockFor are an unavailable, timeout or
	// failure error's: the level asked for, the replicas that answered or
	// were alive, and the replicas the level needed.
	Consistency        Consistency
	Received, BlockFor int32
	// Failures is a read or write failure's count of replicas that failed.
	Failures int32
	// DataPresent is a read timeout's or failure's: whether the replica
	// asked for the data answered.
	DataPresent bool
	// WriteType is a write timeout's or failure's, such as SIMPLE, BATCH or
	// CAS.
	WriteType string
	// Keyspace and Table are an already-exists error's, and a function
	// failure's function name is in Table.
	Keyspace, Table string
	// StatementID is an unprepared error's.
	StatementID []byte
}

func (e *Error) Error() string {
	s := fmt.Sprintf("cassandra: error 0x%04x: %s", e.Code, e.Message)
	switch e.Code {
	case ErrCodeUnavailable:
		s += fmt.Sprintf(" (consistency %s, %d alive of %d required)", e.Consistency, e.Received, e.BlockFor)
	case ErrCodeWriteTimeout, ErrCodeReadTimeout, ErrCodeReadFailure, ErrCodeWriteFailure:
		s += fmt.Sprintf(" (consistency %s, %d of %d)", e.Consistency, e.Received, e.BlockFor)
	case ErrCodeUnprepared:
		s += " (statement " + hex.EncodeToString(e.StatementID) + ")"
	}
	return s
}

// Timeout reports whether the error is a read or write timeout.
func (e *Error) Timeout() bool {
	return e.Code == ErrCodeReadTimeout || e.Code == ErrCodeWriteTimeout
}

func parseError(body []byte) error {
	r := reader{b: body}
	e := &Error{Code: r.int(), Message: r.string()}
	switch e.Code {
	case ErrCodeUnavailable:
		e.Consistency, e.BlockFor, e.Received = Consistency(r.short()), r.int(), r.int()
	case ErrCodeWriteTimeout:
		e.Consistency, e.Received, e.BlockFor, e.WriteType = Consistency(r.short()), r.int(), r.int(), r.string()
	case ErrCodeReadTimeout:
		e.Consistency, e.Received, e.BlockFor, e.DataPresent = Consistency(r.short()), r.int(), r.int(), r.byte() != 0
	case ErrCodeReadFailure:
		e.Consistency, e.Received, e.BlockFor, e.Failures, e.DataPresent = Consistency(r.short()), r.int(), r.int(), r.int(), r.byte() != 0
	case ErrCodeWriteFailure:
		e.Consistency, e.Received, e.BlockFor, e.Failures, e.WriteType = Consistency(r.short()), r.int(), r.int(), r.int(), r.string()
	case ErrCodeFunctionFailure:
		e.Keyspace, e.Table = r.string(), r.string()
	case ErrCodeAlreadyExists:
		e.Keyspace, e.Table = r.string(), r.string()
	case ErrCodeUnprepared:
		e.StatementID = append([]byte(nil), r.shortBytes()...)
	}
	if r.err != nil && e.Message == "" {
		return errMalformed
	}
	return e
}

var (
	// ErrNotFound is returned by Row.Scan when the query returned no rows.
	ErrNotFound = errors.New("cassandra: not found")
	// ErrClosed is returned once the session or connection is closed.
	ErrClosed = errors.New("cassandra: closed")
	// ErrNoHosts is returned when no host could take a request.
	ErrNoHosts = errors.New("cassandra: no host available")
)

// connError is a failure of a connection rather than a server's answer.
type connError struct {
	addr string
	err  error
	// written is set once the request was sent: retrying it may run it
	// twice.
	written bool
}

func (e *connError) Error() string { return "cassandra: " + e.addr + ": " + e.err.Error() }
func (e *connError) Unwrap() error { return e.err }
