// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"context"
	"errors"
	"fmt"
)

// IsolationLevel is a transaction's isolation.
type IsolationLevel int

const (
	// ReadCommitted is Oracle's default.
	ReadCommitted IsolationLevel = iota
	Serializable
)

// TxOptions are a transaction's options.
type TxOptions struct {
	Isolation IsolationLevel
	ReadOnly  bool
}

// Tx is a transaction. Oracle opens one implicitly with the first change;
// the connection stops committing each statement until Commit or Rollback.
type Tx struct {
	c    *Conn
	done bool
}

var errTxDone = errors.New("oracle: transaction already committed or rolled back")

// Begin starts a transaction.
func (c *Conn) Begin(ctx context.Context) (*Tx, error) { return c.BeginTx(ctx, TxOptions{}) }

// BeginTx starts a transaction with options.
func (c *Conn) BeginTx(ctx context.Context, opts TxOptions) (*Tx, error) {
	if c.inTx {
		return nil, errors.New("oracle: a transaction is already open on the connection")
	}
	var set string
	switch {
	case opts.ReadOnly:
		set = "SET TRANSACTION READ ONLY"
	case opts.Isolation == Serializable:
		set = "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
	case opts.Isolation != ReadCommitted:
		return nil, fmt.Errorf("oracle: unknown isolation level %d", opts.Isolation)
	}
	c.inTx = true
	if set != "" {
		if _, err := c.Exec(ctx, set); err != nil {
			c.inTx = false
			return nil, err
		}
	}
	return &Tx{c: c}, nil
}

// InTransaction reports whether a transaction is open.
func (c *Conn) InTransaction() bool { return c.inTx }

// Exec runs a statement in the transaction.
func (tx *Tx) Exec(ctx context.Context, sql string, args ...any) (Result, error) {
	if tx.done {
		return Result{}, errTxDone
	}
	return tx.c.Exec(ctx, sql, args...)
}

// Query runs a query in the transaction.
func (tx *Tx) Query(ctx context.Context, sql string, args ...any) (*Rows, error) {
	if tx.done {
		return nil, errTxDone
	}
	return tx.c.Query(ctx, sql, args...)
}

// QueryRow runs a query in the transaction and returns its first row.
func (tx *Tx) QueryRow(ctx context.Context, sql string, args ...any) *Row {
	if tx.done {
		return &Row{err: errTxDone}
	}
	return tx.c.QueryRow(ctx, sql, args...)
}

// Conn returns the transaction's connection.
func (tx *Tx) Conn() *Conn { return tx.c }

// Commit commits the transaction.
func (tx *Tx) Commit(ctx context.Context) error {
	if tx.done {
		return errTxDone
	}
	tx.done = true
	tx.c.inTx = false
	return tx.c.commit(ctx)
}

// Rollback rolls the transaction back. After Commit it does nothing and
// returns nil, so it can be deferred.
func (tx *Tx) Rollback(ctx context.Context) error {
	if tx.done {
		return nil
	}
	tx.done = true
	tx.c.inTx = false
	return tx.c.rollback(ctx)
}

// BeginFunc runs fn in a transaction, committing if it returns nil and
// rolling back otherwise.
func (c *Conn) BeginFunc(ctx context.Context, fn func(*Tx) error) error {
	tx, err := c.Begin(ctx)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return tx.Commit(ctx)
}
