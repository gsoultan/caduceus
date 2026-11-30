// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import "context"

// Tx is a transaction on one connection.
type Tx struct {
	c    *Conn
	done bool
	// isolation is set when the transaction changed the session's isolation
	// level, which outlives the transaction and is put back after it.
	isolation bool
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
// ErrTxDone.
func (tx *Tx) Commit(ctx context.Context) error { return tx.end(ctx, "COMMIT TRANSACTION") }

// Rollback rolls the transaction back. It is safe to defer: called after
// Commit or Rollback, or on a closed connection, whose transaction the server
// has already discarded, it does nothing and returns nil.
func (tx *Tx) Rollback(ctx context.Context) error {
	if tx.done || tx.c.closed.Load() {
		tx.done = true
		return nil
	}
	// A transaction the server already rolled back, as an error of
	// severity 16 and up can, has nothing left to roll back.
	return tx.end(ctx, "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")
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
	if c.begin != "" {
		// Nothing ran: there is nothing on the server to end.
		c.begin = ""
		return nil
	}
	if tx.isolation {
		sql += ";SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
	}
	_, err := c.Exec(ctx, sql)
	return err
}
