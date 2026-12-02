// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"errors"
)

// ErrInTransaction is returned by Begin on a connection that already has a
// transaction open, which a second START TRANSACTION would silently commit.
var ErrInTransaction = errors.New("mysql: a transaction is already open on the connection")

// Tx is a transaction on one connection.
type Tx struct {
	c    *Conn
	done bool
	// release, set by a Pool, gives the connection back once the
	// transaction is over.
	release func()
}

// Begin starts a transaction.
//
// The START TRANSACTION is not sent on its own: it goes out with the
// transaction's first statement, in the same write, so that beginning costs no
// round trip. A transaction committed or rolled back before any statement ran
// sends nothing at all.
func (c *Conn) Begin(ctx context.Context) (*Tx, error) { return c.BeginTx(ctx, TxOptions{}) }

// BeginTx starts a transaction with options; see Begin.
func (c *Conn) BeginTx(ctx context.Context, options TxOptions) (*Tx, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	if c.open {
		return nil, ErrConnBusy
	}
	if c.InTransaction() {
		return nil, ErrInTransaction
	}
	isolation, begin, err := options.statements()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.isolation, c.begin = isolation, begin
	return &Tx{c: c}, nil
}

// Exec runs a statement in the transaction; see Conn.Exec.
func (tx *Tx) Exec(ctx context.Context, sql string, args ...any) (Result, error) {
	if tx.done {
		return Result{}, ErrTxDone
	}
	return tx.c.Exec(ctx, sql, args...)
}

// Query runs a query in the transaction; see Conn.Query.
func (tx *Tx) Query(ctx context.Context, sql string, args ...any) (*Rows, error) {
	if tx.done {
		return nil, ErrTxDone
	}
	return tx.c.Query(ctx, sql, args...)
}

// QueryRow runs a query in the transaction; see Conn.QueryRow.
func (tx *Tx) QueryRow(ctx context.Context, sql string, args ...any) *Row {
	if tx.done {
		return &Row{err: ErrTxDone}
	}
	return tx.c.QueryRow(ctx, sql, args...)
}

// Conn is the transaction's connection.
func (tx *Tx) Conn() *Conn { return tx.c }

// Commit commits the transaction. Called again, or after Rollback, it returns
// ErrTxDone.
func (tx *Tx) Commit(ctx context.Context) error { return tx.end(ctx, "COMMIT") }

// Rollback rolls the transaction back. It is safe to defer: called after
// Commit or Rollback, or on a closed connection, whose transaction the server
// has already discarded, it does nothing and returns nil.
func (tx *Tx) Rollback(ctx context.Context) error {
	if tx.done || tx.c.closed.Load() {
		tx.done = true
		tx.released()
		return nil
	}
	return tx.end(ctx, "ROLLBACK")
}

func (tx *Tx) end(ctx context.Context, sql string) error {
	if tx.done {
		return ErrTxDone
	}
	c := tx.c
	if c.open {
		return ErrConnBusy
	}
	tx.done = true
	defer tx.released()
	if c.begin != "" {
		// Nothing ran: there is nothing on the server to end.
		c.isolation, c.begin = "", ""
		return nil
	}
	_, err := c.run(ctx, sql, nil)
	return err
}

// released gives the connection back to the pool it came from, once.
func (tx *Tx) released() {
	if f := tx.release; f != nil {
		tx.release = nil
		f()
	}
}
