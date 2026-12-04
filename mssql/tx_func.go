// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"errors"
	"time"
)

// BeginFunc begins a transaction and runs fn in it. It commits when fn
// returns nil and rolls back when fn returns an error or panics; the panic
// then goes on. fn's error is returned, joined with a rollback's if that
// fails too. The rollback runs even when ctx has ended, so a cancelled
// request still leaves no transaction open, bounded then by 5 seconds
// of its own.
func (c *Conn) BeginFunc(ctx context.Context, fn func(*Tx) error) error {
	return c.BeginTxFunc(ctx, TxOptions{}, fn)
}

// BeginTxFunc is BeginFunc with the transaction's options.
func (c *Conn) BeginTxFunc(ctx context.Context, options TxOptions, fn func(*Tx) error) error {
	tx, err := c.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	return runTx(ctx, tx, fn)
}

// rollbackTimeout bounds a rollback sent after the caller's context ended.
const rollbackTimeout = 5 * time.Second

// settleContext is ctx while it is live, and otherwise a context with ctx's
// values and none of its cancellation, bounded by rollbackTimeout.
func settleContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx.Err() == nil {
		return ctx, func() {}
	}
	return context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
}

// runTx runs fn in tx and settles it.
func runTx(ctx context.Context, tx *Tx, fn func(*Tx) error) (err error) {
	// A rollback after a commit, or after a commit that failed, does nothing
	// and returns nil, so this one is safe to defer whatever happens; it is
	// what undoes the transaction on a panic.
	defer func() {
		// A ctx that has ended is replaced, so a cancelled request still
		// leaves no transaction open, but by one bounded by rollbackTimeout:
		// against a server that stopped answering, an unbounded rollback
		// would hold the caller, and its connection, forever. One that runs
		// out closes the connection, which ends the transaction on the
		// server all the same.
		rollbackCtx, cancel := settleContext(ctx)
		defer cancel()
		if rollback := tx.Rollback(rollbackCtx); err != nil && rollback != nil {
			err = errors.Join(err, rollback)
		}
	}()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
