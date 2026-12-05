// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"context"
	"errors"
	"fmt"
)

// Tx is an explicit transaction. Its queries run one after another on its
// connection; running a query while the last one's result is still open
// reads that result into memory first, so both can still be read.
type Tx struct {
	conn *Conn
	// beginOwed is a BEGIN sent, or buffered to be sent with the next
	// request, whose answer has not been read.
	beginOwed bool
	// beginUnsent is a BEGIN still only in the output buffer.
	beginUnsent bool
	done        bool
	err         error
	onClose     func()
}

// Begin starts a transaction. BEGIN is sent with the first query, so it
// costs no round trip of its own.
func (c *Conn) Begin(ctx context.Context) (*Tx, error) {
	return c.BeginTx(ctx, TxConfig{})
}

// BeginTx starts a transaction as config says.
func (c *Conn) BeginTx(ctx context.Context, config TxConfig) (*Tx, error) {
	if c.closed {
		if c.broken != nil {
			return nil, c.broken
		}
		return nil, ErrClosed
	}
	if c.result != nil || c.tx != nil {
		return nil, ErrBusy
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	extra := c.extra(&config)
	start := len(c.out)
	if err := c.message(msgBegin, 1, func(p *packer) error { return p.anyMap(extra) }); err != nil {
		c.out = c.out[:start]
		return nil, err
	}
	tx := &Tx{conn: c, beginOwed: true, beginUnsent: true}
	c.tx = tx
	return tx, nil
}

func (tx *Tx) usable() error {
	if tx.done {
		if tx.err != nil {
			return fmt.Errorf("%w: the transaction failed: %w", ErrClosed, tx.err)
		}
		return ErrClosed
	}
	return nil
}

// Run runs a query in the transaction.
func (tx *Tx) Run(ctx context.Context, query string, params map[string]any) (*Result, error) {
	if err := tx.usable(); err != nil {
		return nil, err
	}
	c := tx.conn
	if c.result != nil {
		if c.result.tx != tx {
			return nil, ErrBusy
		}
		if err := c.result.buffer(ctx); err != nil {
			return nil, tx.broke(err)
		}
	}
	tx.beginUnsent = false
	r, err := c.run(ctx, query, params, nil, tx)
	if err != nil {
		return nil, tx.broke(err)
	}
	return r, nil
}

// broke ends the transaction if err left it or its connection unusable.
func (tx *Tx) broke(err error) error {
	var serverErr *Error
	if errors.As(err, &serverErr) || tx.conn.closed {
		tx.end(err)
	}
	return err
}

func (tx *Tx) end(err error) {
	if !tx.done {
		tx.done = true
		if tx.err == nil {
			tx.err = err
		}
	}
	if tx.conn.tx == tx {
		tx.conn.tx = nil
	}
	if tx.onClose != nil {
		f := tx.onClose
		tx.onClose = nil
		f()
	}
}

// Commit commits the transaction and returns its bookmark. The open
// result, if any, is read to the end first; its records stay readable.
func (tx *Tx) Commit(ctx context.Context) (string, error) {
	if err := tx.usable(); err != nil {
		return "", err
	}
	bookmark, err := tx.settle(ctx, msgCommit)
	tx.end(err)
	return bookmark, err
}

// Rollback rolls the transaction back. After Commit, or once it has
// failed, it does nothing and returns ErrClosed, so it can be deferred.
func (tx *Tx) Rollback(ctx context.Context) error {
	if err := tx.usable(); err != nil {
		if tx.err != nil {
			// The server rolled it back when it failed.
			tx.end(nil)
			return nil
		}
		return err
	}
	c := tx.conn
	if tx.beginUnsent {
		// Nothing has reached the server: forget the BEGIN.
		c.out = c.out[:0]
		tx.end(nil)
		return nil
	}
	_, err := tx.settle(ctx, msgRollback)
	tx.end(err)
	return err
}

func (tx *Tx) settle(ctx context.Context, tag byte) (string, error) {
	c := tx.conn
	if c.result != nil && c.result.tx == tx {
		if err := c.result.buffer(ctx); err != nil {
			return "", err
		}
	}
	if err := c.begin(ctx); err != nil {
		return "", err
	}
	tx.beginUnsent = false
	err := c.message(tag, 0, nil)
	if err == nil {
		err = c.flush()
	}
	var meta map[string]any
	if err == nil && tx.beginOwed {
		tx.beginOwed = false
		if _, err = c.summary(); err != nil {
			err = c.failed(err, 1, tx)
		}
	}
	if err == nil {
		meta, err = c.summary()
		if err != nil {
			err = c.failed(err, 0, tx)
		}
	}
	if err = c.end(err); err != nil {
		return "", err
	}
	bookmark, _ := meta["bookmark"].(string)
	if bookmark != "" {
		c.bookmark = bookmark
	}
	return bookmark, nil
}

// BeginFunc runs fn in a transaction on conn, committing if it returns nil
// and rolling back if it returns an error or panics.
func BeginFunc(ctx context.Context, conn *Conn, config TxConfig, fn func(*Tx) error) (err error) {
	tx, err := conn.BeginTx(ctx, config)
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			panic(p)
		}
	}()
	if err := fn(tx); err != nil {
		if rerr := tx.Rollback(ctx); rerr != nil && !errors.Is(rerr, ErrClosed) {
			return errors.Join(err, rerr)
		}
		return err
	}
	_, err = tx.Commit(ctx)
	return err
}
