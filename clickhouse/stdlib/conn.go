// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"database/sql/driver"
	"errors"

	"github.com/gsoultan/caduceus/clickhouse"
)

// Conn is a database/sql connection.
type Conn struct {
	conn *clickhouse.Conn
	args []any
	// tx is the open transaction, whose INSERTs are batches.
	tx *Tx
}

var (
	_ driver.Conn               = (*Conn)(nil)
	_ driver.ConnBeginTx        = (*Conn)(nil)
	_ driver.ConnPrepareContext = (*Conn)(nil)
	_ driver.ExecerContext      = (*Conn)(nil)
	_ driver.QueryerContext     = (*Conn)(nil)
	_ driver.Pinger             = (*Conn)(nil)
	_ driver.SessionResetter    = (*Conn)(nil)
	_ driver.Validator          = (*Conn)(nil)
	_ driver.NamedValueChecker  = (*Conn)(nil)
)

// Raw is the caduceus connection, for database/sql's Conn.Raw.
func (c *Conn) Raw() *clickhouse.Conn { return c.conn }

// Prepare returns a statement; see PrepareContext.
func (c *Conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext returns a statement. Nothing is prepared on the server,
// which has no prepared statements, except an INSERT in a transaction,
// which starts a batch that each Exec adds a row to.
func (c *Conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if c.conn.IsClosed() {
		return nil, driver.ErrBadConn
	}
	if _, ok := clickhouse.BatchInsert(query); ok && c.tx != nil {
		batch, err := c.conn.PrepareBatch(ctx, query)
		if err != nil {
			return nil, err
		}
		c.tx.batches = append(c.tx.batches, batch)
		return &BatchStmt{batch: batch}, nil
	}
	return &Stmt{conn: c, query: query}, nil
}

// Close closes the connection.
func (c *Conn) Close() error { return c.conn.Close(context.Background()) }

// Begin starts a transaction; see BeginTx.
func (c *Conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx starts what stands for a transaction: the INSERTs prepared in it
// are batches, which Commit sends. ClickHouse has no transactions, so
// isolation levels and read-only are refused.
func (c *Conn) BeginTx(_ context.Context, options driver.TxOptions) (driver.Tx, error) {
	if c.conn.IsClosed() {
		return nil, driver.ErrBadConn
	}
	if options.ReadOnly || options.Isolation != driver.IsolationLevel(0) {
		return nil, errTxOptions
	}
	if c.tx != nil {
		return nil, errInTx
	}
	c.tx = &Tx{conn: c}
	return c.tx, nil
}

// ExecContext runs a statement.
func (c *Conn) ExecContext(ctx context.Context, query string, named []driver.NamedValue) (driver.Result, error) {
	if c.conn.IsClosed() {
		return nil, driver.ErrBadConn
	}
	result, err := c.conn.Exec(ctx, query, c.bind(named)...)
	if err != nil {
		return nil, err
	}
	return Result{result: result}, nil
}

// QueryContext runs a query.
func (c *Conn) QueryContext(ctx context.Context, query string, named []driver.NamedValue) (driver.Rows, error) {
	if c.conn.IsClosed() {
		return nil, driver.ErrBadConn
	}
	rows, err := c.conn.Query(ctx, query, c.bind(named)...)
	if err != nil {
		return nil, err
	}
	return newRows(rows), nil
}

func (c *Conn) bind(named []driver.NamedValue) []any {
	if len(named) == 0 {
		return nil
	}
	c.args = c.args[:0]
	for _, nv := range named {
		if nv.Name != "" {
			c.args = append(c.args, clickhouse.Named(nv.Name, nv.Value))
			continue
		}
		c.args = append(c.args, nv.Value)
	}
	return c.args
}

// Ping checks that the server answers.
func (c *Conn) Ping(ctx context.Context) error {
	if c.conn.IsClosed() {
		return driver.ErrBadConn
	}
	return c.conn.Ping(ctx)
}

// ResetSession checks the connection can be reused. ClickHouse sessions
// over the native protocol hold no state a caller can leave behind: settings
// go with each query.
func (c *Conn) ResetSession(context.Context) error {
	if !c.IsValid() {
		return driver.ErrBadConn
	}
	// A connection the server closed while it sat idle is refused here, so
	// database/sql opens another rather than failing the caller with it.
	if c.conn.CheckConn() != nil {
		return driver.ErrBadConn
	}
	return nil
}

// IsValid reports whether the connection can be handed out again.
func (c *Conn) IsValid() bool { return !c.conn.IsClosed() && !c.conn.Busy() }

// CheckNamedValue takes every argument as it is: the driver binds the types
// it knows, driver.Valuer among them, and refuses the rest when it runs.
func (c *Conn) CheckNamedValue(*driver.NamedValue) error { return nil }

var (
	errTxOptions = errors.New("clickhouse: ClickHouse has no transactions, so no isolation levels or read-only ones")
	errInTx      = errors.New("clickhouse: a transaction is already open on the connection")
)
