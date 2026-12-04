// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"

	"github.com/gsoultan/caduceus/mysql"
)

// Conn is a database/sql connection. Raw gives the mysql.Conn under it, for
// use inside sql.Conn.Raw.
type Conn struct {
	conn *mysql.Conn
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

// Raw is the connection under the driver's.
func (c *Conn) Raw() *mysql.Conn { return c.conn }

// Prepare prepares a statement.
func (c *Conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext prepares a statement on the server, where it stays in the
// connection's cache; Close on the statement leaves it there.
func (c *Conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if c.conn.IsClosed() {
		return nil, driver.ErrBadConn
	}
	description, err := c.conn.Prepare(ctx, query)
	if err != nil {
		return nil, err
	}
	return &Stmt{conn: c, query: query, params: description.Params}, nil
}

// Close closes the connection.
func (c *Conn) Close() error { return c.conn.Close(context.Background()) }

// Begin starts a transaction.
func (c *Conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx starts a transaction; see mysql.Conn.Begin, which sends nothing
// until the transaction's first statement.
func (c *Conn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	if c.conn.IsClosed() {
		return nil, driver.ErrBadConn
	}
	isolation, err := isolationLevel(options.Isolation)
	if err != nil {
		return nil, err
	}
	tx, err := c.conn.BeginTx(ctx, mysql.TxOptions{Isolation: isolation, ReadOnly: options.ReadOnly})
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

// bind makes the arguments a slice the connection reuses.
func (c *Conn) bind(named []driver.NamedValue) []any {
	if len(named) == 0 {
		return nil
	}
	c.args = c.args[:0]
	for _, nv := range named {
		c.args = append(c.args, nv.Value)
	}
	return c.args
}

// Ping checks the server answers.
func (c *Conn) Ping(ctx context.Context) error {
	if c.conn.IsClosed() {
		return driver.ErrBadConn
	}
	return c.conn.Ping(ctx)
}

// ResetSession refuses a connection that is broken or still has a result
// open. It sends nothing: COM_RESET_CONNECTION would cost a round trip every
// time database/sql hands the connection out.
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

// IsValid reports whether the connection can be used again.
func (c *Conn) IsValid() bool { return !c.conn.IsClosed() && !c.conn.Busy() }

// CheckNamedValue passes every argument to the connection unconverted, which
// binds what database/sql would convert and more, such as uint64 beyond
// int64. Named arguments are refused: MySQL has only "?".
func (c *Conn) CheckNamedValue(nv *driver.NamedValue) error {
	if nv.Name != "" {
		return fmt.Errorf("mysql: named argument %q: MySQL takes only positional arguments", nv.Name)
	}
	return nil
}

var errIsolation = errors.New("mysql: unsupported isolation level")
