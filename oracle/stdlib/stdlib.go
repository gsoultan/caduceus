// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package stdlib is a database/sql driver over caduceus/oracle, registered
// as "caduceus-oracle":
//
//	import _ "github.com/gsoultan/caduceus/oracle/stdlib"
//
//	db, err := sql.Open("caduceus-oracle", "oracle://app:secret@db:1521/ORCLPDB1")
//
// The connection string is what oracle.ParseConfig reads. Arguments are
// :1, :2 or :name placeholders, bound in order. An OUT argument of a PL/SQL
// block is sql.Out, or oracle.Out.
package stdlib

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"time"

	"github.com/gsoultan/caduceus/oracle"
)

func init() { sql.Register("caduceus-oracle", Driver{}) }

// Driver is the database/sql driver.
type Driver struct{}

var (
	_ driver.Driver        = Driver{}
	_ driver.DriverContext = Driver{}
)

// Open opens a connection; database/sql calls it when no Connector is used.
func (d Driver) Open(dsn string) (driver.Conn, error) {
	connector, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return connector.Connect(context.Background())
}

// OpenConnector parses dsn once, for every connection the pool opens.
func (Driver) OpenConnector(dsn string) (driver.Connector, error) {
	config, err := oracle.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	return NewConnector(config), nil
}

// Connector opens connections with one parsed configuration, for sql.OpenDB.
type Connector struct {
	config *oracle.Config
}

var _ driver.Connector = (*Connector)(nil)

// NewConnector returns a Connector for config, which it copies.
func NewConnector(config *oracle.Config) *Connector { return &Connector{config: config.Copy()} }

// Connect opens a connection.
func (c *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := oracle.ConnectConfig(ctx, c.config.Copy())
	if err != nil {
		return nil, err
	}
	return &Conn{conn: conn}, nil
}

// Driver returns the Driver.
func (*Connector) Driver() driver.Driver { return Driver{} }

// Conn is a database/sql connection.
type Conn struct {
	conn *oracle.Conn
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
func (c *Conn) Raw() *oracle.Conn { return c.conn }

// Prepare returns a statement.
func (c *Conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext returns a statement, which the server parses when it runs.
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

// BeginTx starts a transaction: read committed or serializable, or read
// only.
func (c *Conn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	if c.conn.IsClosed() {
		return nil, driver.ErrBadConn
	}
	opts := oracle.TxOptions{ReadOnly: options.ReadOnly}
	switch sql.IsolationLevel(options.Isolation) {
	case sql.LevelDefault, sql.LevelReadCommitted:
	case sql.LevelSerializable:
		opts.Isolation = oracle.Serializable
	default:
		return nil, errors.New("oracle: unsupported isolation level")
	}
	tx, err := c.conn.BeginTx(ctx, opts)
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
	r, err := c.conn.Exec(ctx, query, bind(named)...)
	if err != nil {
		return nil, err
	}
	return driver.RowsAffected(r.RowsAffected), nil
}

// QueryContext runs a query.
func (c *Conn) QueryContext(ctx context.Context, query string, named []driver.NamedValue) (driver.Rows, error) {
	if c.conn.IsClosed() {
		return nil, driver.ErrBadConn
	}
	rows, err := c.conn.Query(ctx, query, bind(named)...)
	if err != nil {
		return nil, err
	}
	return &Rows{rows: rows}, nil
}

func bind(named []driver.NamedValue) []any {
	if len(named) == 0 {
		return nil
	}
	args := make([]any, len(named))
	for i, nv := range named {
		v := nv.Value
		if o, ok := v.(sql.Out); ok {
			v = oracle.Out{Dest: o.Dest, In: o.In}
		}
		args[i] = v
	}
	return args
}

// Ping checks that the server answers.
func (c *Conn) Ping(ctx context.Context) error {
	if c.conn.IsClosed() {
		return driver.ErrBadConn
	}
	return c.conn.Ping(ctx)
}

// ResetSession reports a closed connection as bad; a transaction left open
// is rolled back.
func (c *Conn) ResetSession(ctx context.Context) error {
	if c.conn.IsClosed() {
		return driver.ErrBadConn
	}
	return nil
}

// IsValid reports whether the connection can be handed out again.
func (c *Conn) IsValid() bool { return !c.conn.IsClosed() }

// CheckNamedValue takes every argument as it is: the driver binds the types
// it knows, sql.Out and driver.Valuer among them, and refuses the rest when
// it runs.
func (c *Conn) CheckNamedValue(*driver.NamedValue) error { return nil }

// Stmt is a statement; it runs as Conn's ExecContext and QueryContext do.
type Stmt struct {
	conn  *Conn
	query string
}

var (
	_ driver.Stmt             = (*Stmt)(nil)
	_ driver.StmtExecContext  = (*Stmt)(nil)
	_ driver.StmtQueryContext = (*Stmt)(nil)
)

// Close does nothing: the server's cursor closes after each run.
func (s *Stmt) Close() error { return nil }

// NumInput returns -1: the arguments are not counted ahead.
func (s *Stmt) NumInput() int { return -1 }

// Exec runs the statement.
func (s *Stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), values(args))
}

// Query runs the query.
func (s *Stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), values(args))
}

// ExecContext runs the statement.
func (s *Stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

// QueryContext runs the query.
func (s *Stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

func values(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, a := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	return out
}

// Tx is a transaction.
type Tx struct {
	tx  *oracle.Tx
	ctx context.Context
}

// Commit commits the transaction.
func (t *Tx) Commit() error { return t.tx.Commit(context.WithoutCancel(t.ctx)) }

// Rollback rolls the transaction back.
func (t *Tx) Rollback() error { return t.tx.Rollback(context.WithoutCancel(t.ctx)) }

// Rows is a query's result.
type Rows struct {
	rows  *oracle.Rows
	names []string
}

var (
	_ driver.Rows                           = (*Rows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*Rows)(nil)
	_ driver.RowsColumnTypeNullable         = (*Rows)(nil)
	_ driver.RowsColumnTypeScanType         = (*Rows)(nil)
	_ driver.RowsColumnTypePrecisionScale   = (*Rows)(nil)
)

// Columns returns the column names.
func (r *Rows) Columns() []string {
	if r.names == nil {
		cols := r.rows.Columns()
		r.names = make([]string, len(cols))
		for i := range cols {
			r.names[i] = cols[i].Name
		}
	}
	return r.names
}

// Close releases the cursor.
func (r *Rows) Close() error { return r.rows.Close() }

// Next reads the next row: NUMBER as int64 when it is a whole number in
// range and as its decimal text otherwise, INTERVAL DAY TO SECOND as
// nanoseconds, INTERVAL YEAR TO MONTH as text.
func (r *Rows) Next(dest []driver.Value) error {
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	vals, err := r.rows.Values()
	if err != nil {
		return err
	}
	for i, v := range vals {
		switch x := v.(type) {
		case oracle.Number:
			dest[i] = string(x)
		case float32:
			dest[i] = float64(x)
		case time.Duration:
			dest[i] = int64(x)
		case oracle.IntervalYM:
			dest[i] = x.String()
		default:
			dest[i] = v
		}
	}
	return nil
}

// ColumnTypeDatabaseTypeName returns the column's type name.
func (r *Rows) ColumnTypeDatabaseTypeName(i int) string {
	return r.rows.Columns()[i].DatabaseTypeName()
}

// ColumnTypeNullable reports whether the column may be NULL.
func (r *Rows) ColumnTypeNullable(i int) (nullable, ok bool) {
	return r.rows.Columns()[i].Nullable, true
}

// ColumnTypePrecisionScale returns a NUMBER's precision and scale.
func (r *Rows) ColumnTypePrecisionScale(i int) (precision, scale int64, ok bool) {
	c := r.rows.Columns()[i]
	if c.DatabaseTypeName() != "NUMBER" {
		return 0, 0, false
	}
	return int64(c.Precision), int64(c.Scale), true
}

var (
	scanString = reflect.TypeFor[string]()
	scanBytes  = reflect.TypeFor[[]byte]()
	scanTime   = reflect.TypeFor[time.Time]()
	scanFloat  = reflect.TypeFor[float64]()
	scanInt    = reflect.TypeFor[int64]()
	scanBool   = reflect.TypeFor[bool]()
	scanAny    = reflect.TypeFor[any]()
)

// ColumnTypeScanType returns the Go type Next gives for the column.
func (r *Rows) ColumnTypeScanType(i int) reflect.Type {
	c := r.rows.Columns()[i]
	switch c.DatabaseTypeName() {
	case "VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "CLOB", "NCLOB", "LONG", "ROWID", "UROWID", "INTERVAL YEAR TO MONTH":
		return scanString
	case "RAW", "LONG RAW", "BLOB":
		return scanBytes
	case "DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITH LOCAL TIME ZONE":
		return scanTime
	case "BINARY_FLOAT", "BINARY_DOUBLE":
		return scanFloat
	case "INTERVAL DAY TO SECOND":
		return scanInt
	case "BOOLEAN":
		return scanBool
	case "NUMBER":
		if c.Scale == 0 && c.Precision > 0 && c.Precision <= 18 {
			return scanInt
		}
	}
	return scanAny
}
