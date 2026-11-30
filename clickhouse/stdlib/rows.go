// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"database/sql"
	"database/sql/driver"
	"io"
	"reflect"
	"time"

	"github.com/gsoultan/caduceus/clickhouse"
)

// Rows is a database/sql result.
type Rows struct {
	rows  *clickhouse.Rows
	names []string
}

var (
	_ driver.Rows                           = (*Rows)(nil)
	_ driver.RowsColumnScanner              = (*Rows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*Rows)(nil)
	_ driver.RowsColumnTypeNullable         = (*Rows)(nil)
	_ driver.RowsColumnTypeScanType         = (*Rows)(nil)
)

func newRows(rows *clickhouse.Rows) *Rows { return &Rows{rows: rows} }

// Columns names the columns.
func (r *Rows) Columns() []string {
	if r.names == nil {
		columns := r.rows.Columns()
		r.names = make([]string, len(columns))
		for i := range columns {
			r.names[i] = columns[i].Name
		}
	}
	return r.names
}

// Close skips what is left of the result.
func (r *Rows) Close() error { return r.rows.Close() }

// Next reads the next row into dest, each value its column's natural Go
// type, nil for NULL.
func (r *Rows) Next(dest []driver.Value) error {
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	for i := range dest {
		dest[i] = r.rows.Value(i)
	}
	return nil
}

// NextRow moves to the next row, for database/sql to scan column by column
// with ScanColumn. It is what database/sql calls from Go 1.27 on, in place of
// Next.
func (r *Rows) NextRow() error {
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	return nil
}

// ScanColumn reads column i straight into dest when dest is a type the
// driver decodes into itself, so that a value never passes through a
// driver.Value, which would cost an allocation for every boxed number and
// time. Any other destination gets database/sql's own conversion of the
// value, exactly as Next would have given it.
func (r *Rows) ScanColumn(scanCtx driver.ScanContext, i int, dest any) error {
	switch dest.(type) {
	case *string, *[]byte, *int64, *int, *int32, *int16, *int8, *uint64, *uint,
		*uint32, *uint16, *uint8, *float64, *float32, *bool, *time.Time,
		*sql.NullString, *sql.NullInt64, *sql.NullInt32, *sql.NullInt16,
		*sql.NullFloat64, *sql.NullTime, *sql.NullBool:
		return r.rows.ScanColumn(i, dest)
	}
	return sql.ConvertAssign(scanCtx, dest, r.rows.Value(i))
}

// ColumnTypeDatabaseTypeName is the column's type, such as "UInt64" or
// "Nullable(String)".
func (r *Rows) ColumnTypeDatabaseTypeName(i int) string {
	return r.rows.Columns()[i].DatabaseTypeName()
}

// ColumnTypeNullable reports whether the column may hold NULL.
func (r *Rows) ColumnTypeNullable(i int) (nullable, ok bool) {
	return r.rows.Columns()[i].Nullable(), true
}

// ColumnTypeScanType is the Go type Next gives a value of the column in.
func (r *Rows) ColumnTypeScanType(i int) reflect.Type {
	return r.rows.Columns()[i].ScanType()
}
