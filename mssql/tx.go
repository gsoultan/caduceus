// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"errors"
)

// Tx is a transaction on one connection.
type Tx struct {
	c    *Conn
	done bool
	// isolation is set when the transaction changed the session's isolation
	// level, which outlives the transaction and is put back after it.
	isolation bool
	// release, set by a Pool, gives the connection back once the
	// transaction is over.
	release func()
}

// Begin starts a transaction.
//
// The BEGIN TRANSACTION is not sent on its own when it need not be: it goes
// at the head of the transaction's first statement if that is a batch, in
// the same round trip. A statement with arguments, an RPC, cannot carry it,
// and is preceded by it. A transaction committed or rolled back before any
// statement ran sends nothing at all.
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
	begin, err := options.begin()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.begin = begin
	c.txOpen, c.aborted = true, false
	return &Tx{c: c, isolation: options.Isolation != ""}, nil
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
// ErrTxDone. In a transaction the server rolled back on its own, it returns
// ErrTxAborted.
func (tx *Tx) Commit(ctx context.Context) error {
	if err := tx.finish(); err != nil {
		return err
	}
	defer tx.released()
	if tx.c.aborted {
		tx.c.aborted = false
		return errors.Join(ErrTxAborted, tx.restore(ctx))
	}
	return tx.end(ctx, "COMMIT TRANSACTION")
}

// Rollback rolls the transaction back. It is safe to defer: called after
// Commit or Rollback, or on a closed connection, whose transaction the server
// has already discarded, it does nothing and returns nil.
func (tx *Tx) Rollback(ctx context.Context) error {
	if tx.done || tx.c.closed.Load() {
		tx.done = true
		tx.released()
		return nil
	}
	if err := tx.finish(); err != nil {
		return err
	}
	defer tx.released()
	if tx.c.aborted {
		// The server rolled it back already.
		tx.c.aborted = false
		return tx.restore(ctx)
	}
	// A transaction the server already rolled back, as an error of
	// severity 16 and up can, has nothing left to roll back.
	return tx.end(ctx, "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")
}

// released gives the connection back to the pool it came from, once.
func (tx *Tx) released() {
	if f := tx.release; f != nil {
		tx.release = nil
		f()
	}
}

// finish marks the transaction done, if it can be.
func (tx *Tx) finish() error {
	if tx.done {
		return ErrTxDone
	}
	if tx.c.open {
		return ErrConnBusy
	}
	tx.done = true
	tx.c.txOpen = false
	return nil
}

// end ends the transaction with sql, and puts back the isolation level.
func (tx *Tx) end(ctx context.Context, sql string) error {
	c := tx.c
	if c.begin != "" {
		// Nothing ran: there is nothing on the server to end.
		c.begin = ""
		return nil
	}
	if tx.isolation {
		sql += ";" + readCommitted
	}
	_, err := c.exec(ctx, sql, nil)
	return err
}

// restore puts back the isolation level a transaction the server ended
// changed.
func (tx *Tx) restore(ctx context.Context) error {
	if !tx.isolation {
		return nil
	}
	_, err := tx.c.exec(ctx, readCommitted, nil)
	return err
}

const readCommitted = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
