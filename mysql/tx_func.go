// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"errors"
)

// BeginFunc begins a transaction and runs fn in it. It commits when fn
// returns nil and rolls back when fn returns an error or panics; the panic
// then goes on. fn's error is returned, joined with a rollback's if that
// fails too. The rollback runs even when ctx has ended, so a cancelled
// request still leaves no transaction open.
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

// runTx runs fn in tx and settles it.
func runTx(ctx context.Context, tx *Tx, fn func(*Tx) error) (err error) {
	// A rollback after a commit, or after a commit that failed, does nothing
	// and returns nil, so this one is safe to defer whatever happens; it is
	// what undoes the transaction on a panic.
	defer func() {
		if rollback := tx.Rollback(context.WithoutCancel(ctx)); err != nil && rollback != nil {
			err = errors.Join(err, rollback)
		}
	}()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
