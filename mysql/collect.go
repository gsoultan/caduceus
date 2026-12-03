// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"errors"
	"fmt"

	"github.com/gsoultan/caduceus/internal/rowmap"
)

// ErrTooManyRows is CollectExactlyOneRow finding a second row.
var ErrTooManyRows = errors.New("mysql: too many rows in result set")

// errNilRows and errNilRowTo are a collecting function handed nil rows, as
// Query returns with an error, or a nil RowToFunc.
var (
	errNilRows  = errors.New("mysql: rows are nil; check the error Query returned")
	errNilRowTo = errors.New("mysql: RowToFunc is nil")
)

// CollectableRow is the row a RowToFunc reads: the current row of a *Rows.
type CollectableRow interface {
	// Columns describes the result's columns.
	Columns() []Column
	// Scan decodes the row into dest, one destination per column.
	Scan(dest ...any) error
	// Values decodes every column into a freshly allocated slice.
	Values() ([]any, error)
	// RawValues returns the row's undecoded values.
	RawValues() [][]byte
}

var _ CollectableRow = (*Rows)(nil)

// RowToFunc turns the current row into a T, for CollectRows and its kin.
type RowToFunc[T any] func(row CollectableRow) (T, error)

// RowTo is a RowToFunc for a result of one column, scanned into a T.
//
//	ids, err := mysql.CollectRows(rows, mysql.RowTo[int64])
func RowTo[T any](row CollectableRow) (T, error) {
	var value T
	err := row.Scan(&value)
	return value, err
}

// RowToAddrOf is RowTo returning a pointer to the value, a fresh one for each
// row.
func RowToAddrOf[T any](row CollectableRow) (*T, error) {
	value := new(T)
	if err := row.Scan(value); err != nil {
		return nil, err
	}
	return value, nil
}

// RowToMap is a RowToFunc that maps each column's name to its value, decoded
// as Values decodes it. Of two columns with one name, the later is kept.
func RowToMap(row CollectableRow) (map[string]any, error) {
	values, err := row.Values()
	if err != nil {
		return nil, err
	}
	columns := row.Columns()
	if len(columns) != len(values) {
		return nil, fmt.Errorf("mysql: %d columns described, %d values in the row", len(columns), len(values))
	}
	m := make(map[string]any, len(values))
	for i, value := range values {
		m[columns[i].Name] = value
	}
	return m, nil
}

// RowToStructByPos is a RowToFunc that scans the n-th column into the n-th
// exported field of T, a struct. A field tagged db:"-" is skipped, and the
// fields of an embedded struct count in its place. The result must have as
// many columns as T has such fields.
func RowToStructByPos[T any](row CollectableRow) (T, error) {
	var value T
	err := scanStruct(row, &value, rowmap.ByPos)
	return value, err
}

// RowToAddrOfStructByPos is RowToStructByPos returning a pointer.
func RowToAddrOfStructByPos[T any](row CollectableRow) (*T, error) {
	return addrOf[T](row, rowmap.ByPos)
}

// RowToStructByName is a RowToFunc that scans each column into the exported
// field of T, a struct, of its name: its db tag, matched exactly, or else its
// Go name, matched without regard to case or underscores, so UserID takes
// user_id. Embedded structs are flattened, and T's own field shadows an
// embedded one of the same name. Every column must have a field and every
// field a column. The match is derived once for each struct type and set of
// columns, and kept.
func RowToStructByName[T any](row CollectableRow) (T, error) {
	var value T
	err := scanStruct(row, &value, rowmap.ByName)
	return value, err
}

// RowToAddrOfStructByName is RowToStructByName returning a pointer.
func RowToAddrOfStructByName[T any](row CollectableRow) (*T, error) {
	return addrOf[T](row, rowmap.ByName)
}

// RowToStructByNameLax is RowToStructByName that leaves a field without a
// column at its zero value. Every column must still have a field.
func RowToStructByNameLax[T any](row CollectableRow) (T, error) {
	var value T
	err := scanStruct(row, &value, rowmap.ByNameLax)
	return value, err
}

// RowToAddrOfStructByNameLax is RowToStructByNameLax returning a pointer.
func RowToAddrOfStructByNameLax[T any](row CollectableRow) (*T, error) {
	return addrOf[T](row, rowmap.ByNameLax)
}

// columnNames names a result's columns for rowmap.
type columnNames []Column

func (c columnNames) Len() int          { return len(c) }
func (c columnNames) Name(i int) string { return c[i].Name }

func addrOf[T any](row CollectableRow, how rowmap.Mapping) (*T, error) {
	value := new(T)
	if err := scanStruct(row, value, how); err != nil {
		return nil, err
	}
	return value, nil
}

func scanStruct[T any](row CollectableRow, ptr *T, how rowmap.Mapping) error {
	return rowmap.ScanStruct(row, columnNames(row.Columns()), ptr, how)
}

// collectable refuses what a collecting function cannot read.
func collectable[T any](rows *Rows, fn RowToFunc[T]) error {
	switch {
	case rows == nil:
		return errNilRows
	case fn == nil:
		rows.Close()
		return errNilRowTo
	}
	return nil
}

// CollectRows calls fn for every row and returns the results. It closes rows,
// whatever happens, and returns the error that ended them, or the first one
// fn returns.
//
//	rows, err := conn.Query(ctx, "SELECT id, name FROM users")
//	if err != nil {
//		return err
//	}
//	users, err := mysql.CollectRows(rows, mysql.RowToStructByName[User])
func CollectRows[T any](rows *Rows, fn RowToFunc[T]) ([]T, error) {
	return AppendRows([]T{}, rows, fn)
}

// AppendRows is CollectRows appending to slice. On an error it returns nil.
func AppendRows[T any, S ~[]T](slice S, rows *Rows, fn RowToFunc[T]) (S, error) {
	if err := collectable(rows, fn); err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		value, err := fn(rows)
		if err != nil {
			return nil, err
		}
		slice = append(slice, value)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return slice, nil
}

// CollectOneRow calls fn for the first row and returns the result, or
// ErrNoRows when there is none. Any rows after the first are skipped. It
// closes rows, whatever happens.
func CollectOneRow[T any](rows *Rows, fn RowToFunc[T]) (T, error) {
	var zero T
	if err := collectable(rows, fn); err != nil {
		return zero, err
	}
	defer rows.Close()
	if !rows.Next() {
		return zero, noRow(rows)
	}
	value, err := fn(rows)
	if err != nil {
		return zero, err
	}
	if err := rows.Close(); err != nil {
		return zero, err
	}
	return value, nil
}

// CollectExactlyOneRow is CollectOneRow that returns ErrTooManyRows when the
// result has more than one row.
func CollectExactlyOneRow[T any](rows *Rows, fn RowToFunc[T]) (T, error) {
	var zero T
	if err := collectable(rows, fn); err != nil {
		return zero, err
	}
	defer rows.Close()
	if !rows.Next() {
		return zero, noRow(rows)
	}
	value, err := fn(rows)
	if err != nil {
		return zero, err
	}
	if rows.Next() {
		return zero, ErrTooManyRows
	}
	if err := rows.Close(); err != nil {
		return zero, err
	}
	return value, nil
}

// noRow is why a result that was to have a row has none: the error that
// ended it, or ErrNoRows.
func noRow(rows *Rows) error {
	if err := rows.Close(); err != nil {
		return err
	}
	return ErrNoRows
}

// ForEachRow scans every row into scans and calls fn after each. It closes
// rows, whatever happens, and stops at the first error, its own, Scan's or
// fn's.
func ForEachRow(rows *Rows, scans []any, fn func() error) error {
	if rows == nil {
		return errNilRows
	}
	defer rows.Close()
	for rows.Next() {
		if err := rows.Scan(scans...); err != nil {
			return err
		}
		if fn != nil {
			if err := fn(); err != nil {
				return err
			}
		}
	}
	return rows.Close()
}
