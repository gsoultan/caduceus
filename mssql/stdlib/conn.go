// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"database/sql/driver"
	"errors"

	"github.com/gsoultan/caduceus/mssql"
)

// Conn is a database/sql connection.
type Conn struct {
	conn *mssql.Conn
	args []any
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
func (c *Conn) Raw() *mssql.Conn { return c.conn }

// Prepare returns a statement; see Stmt.
func (c *Conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext returns a statement; see Stmt.
func (c *Conn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	if c.conn.IsClosed() {
		return nil, driver.ErrBadConn
	}
	return &Stmt{conn: c, query: query}, nil
}

// Close closes the connection.
func (c *Conn) Close() error { return c.conn.Close(context.Background()) }

// Begin starts a transaction.
func (c *Conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx starts a transaction. SQL Server has no read-only transactions.
func (c *Conn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	if c.conn.IsClosed() {
		return nil, driver.ErrBadConn
	}
	if options.ReadOnly {
		return nil, errReadOnly
	}
	isolation, err := isolationLevel(options.Isolation)
	if err != nil {
		return nil, err
	}
	tx, err := c.conn.BeginTx(ctx, mssql.TxOptions{Isolation: isolation})
	if err != nil {
		return nil, err
	}
	return &Tx{tx: tx, ctx: ctx}, nil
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
			c.args = append(c.args, mssql.NamedArg{Name: nv.Name, Value: nv.Value})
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

// ResetSession has the server reset the session with the next request, at no
// cost of a round trip: what one caller left in it, temporary tables, SET
// options, the isolation level, is gone for the next.
func (c *Conn) ResetSession(context.Context) error {
	if !c.IsValid() {
		return driver.ErrBadConn
	}
	// A connection the server closed while it sat idle is refused here, so
	// database/sql opens another rather than failing the caller with it.
	if c.conn.CheckConn() != nil {
		return driver.ErrBadConn
	}
	c.conn.ResetSession()
	return nil
}

// IsValid reports whether the connection can be handed out again.
func (c *Conn) IsValid() bool { return !c.conn.IsClosed() && !c.conn.Busy() }

// CheckNamedValue takes every argument as it is: the driver binds the types
// it knows, driver.Valuer among them, and refuses the rest when it runs.
func (c *Conn) CheckNamedValue(*driver.NamedValue) error { return nil }

var (
	errIsolation = errors.New("mssql: unsupported isolation level")
	errReadOnly  = errors.New("mssql: SQL Server has no read-only transactions")
)
