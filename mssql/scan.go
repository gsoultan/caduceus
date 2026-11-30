// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"reflect"
	"time"
)

var errNull = errors.New("NULL into a type that cannot hold it; scan into a pointer or a sql.Null type")

// Scan reads the current row into dest, one destination for each column.
//
// A destination is a pointer to a string, []byte, sql.RawBytes, bool, an
// integer or float type, time.Time or any; a sql.Scanner; or a pointer to
// any of those pointers, which NULL sets to nil. A nil destination skips its
// column. *any receives int64 for the integers, bool for bit, float64 or
// float32 for float and real, string for text, decimal and money,
// time.Time for the dates and times, and []byte for binary and
// uniqueidentifier, in its wire order, as go-mssqldb gives it.
//
// Strings and []byte are copies; sql.RawBytes aliases the read buffer and is
// valid until the next call to Next.
func (r *Rows) Scan(dest ...any) error {
	if len(dest) != len(r.values) {
		return fmt.Errorf("mssql: Scan got %d destinations for %d columns", len(dest), len(r.values))
	}
	for i, d := range dest {
		if err := r.scanColumn(i, d); err != nil {
			return fmt.Errorf("mssql: scanning column %d (%s): %w", i, r.columns[i].Name, err)
		}
	}
	return nil
}

// ScanColumn reads column i of the current row into dest, as Scan does.
func (r *Rows) ScanColumn(i int, dest any) error {
	if i < 0 || i >= len(r.values) {
		return fmt.Errorf("mssql: no column %d in a result of %d", i, len(r.values))
	}
	return r.scanColumn(i, dest)
}

func (r *Rows) scanColumn(i int, dest any) error {
	if r.values[i] == nil {
		return r.scanNull(dest)
	}
	switch d := dest.(type) {
	case *string:
		s, err := r.string(i)
		*d = s
		return err
	case *int64:
		n, err := r.int64(i)
		*d = n
		return err
	case *int:
		n, err := r.int64(i)
		*d = int(n)
		return err
	case *int32:
		return scanSigned(r, i, d, math.MinInt32, math.MaxInt32)
	case *float64:
		f, err := r.float64(i)
		*d = f
		return err
	case *time.Time:
		t, err := r.time(i)
		*d = t
		return err
	case *bool:
		b, err := r.bool(i)
		*d = b
		return err
	case *sql.NullString:
		s, err := r.string(i)
		*d = sql.NullString{String: s, Valid: err == nil}
		return err
	case *sql.NullInt64:
		n, err := r.int64(i)
		*d = sql.NullInt64{Int64: n, Valid: err == nil}
		return err
	case *sql.NullInt32:
		var n int32
		err := scanSigned(r, i, &n, math.MinInt32, math.MaxInt32)
		*d = sql.NullInt32{Int32: n, Valid: err == nil}
		return err
	case *sql.NullFloat64:
		f, err := r.float64(i)
		*d = sql.NullFloat64{Float64: f, Valid: err == nil}
		return err
	case *sql.NullTime:
		t, err := r.time(i)
		*d = sql.NullTime{Time: t, Valid: err == nil}
		return err
	case *sql.NullBool:
		b, err := r.bool(i)
		*d = sql.NullBool{Bool: b, Valid: err == nil}
		return err
	case *[]byte:
		text, err := r.bytes(i)
		*d = append(make([]byte, 0, len(text)), text...)
		return err
	case *sql.RawBytes:
		text, err := r.bytes(i)
		*d = text
		return err
	case *int16:
		return scanSigned(r, i, d, math.MinInt16, math.MaxInt16)
	case *int8:
		return scanSigned(r, i, d, math.MinInt8, math.MaxInt8)
	case *uint64:
		u, err := r.uint64(i)
		*d = u
		return err
	case *uint:
		u, err := r.uint64(i)
		*d = uint(u)
		return err
	case *uint32:
		return scanUnsigned(r, i, d, math.MaxUint32)
	case *uint16:
		return scanUnsigned(r, i, d, math.MaxUint16)
	case *uint8:
		return scanUnsigned(r, i, d, math.MaxUint8)
	case *float32:
		f, err := r.float64(i)
		*d = float32(f)
		return err
	case *any:
		v, err := r.natural(i)
		*d = v
		return err
	case sql.Scanner:
		v, err := r.driverValue(i)
		if err != nil {
			return err
		}
		return d.Scan(v)
	case nil:
		return nil
	}
	return r.scanReflect(i, dest)
}

// string is the value as text.
func (r *Rows) string(i int) (string, error) {
	if col := &r.columns[i]; col.kind == kindNChar {
		return decodeUTF16(r.values[i]), nil
	}
	text, err := r.text(i)
	return string(text), err
}

// bytes is the value's bytes: as sent for binary and uniqueidentifier, else
// its text.
func (r *Rows) bytes(i int) ([]byte, error) {
	if r.columns[i].kind == kindGUID {
		return r.values[i], nil
	}
	return r.text(i)
}

func scanSigned[T int8 | int16 | int32](r *Rows, i int, d *T, lo, hi int64) error {
	n, err := r.int64(i)
	if err != nil {
		return err
	}
	if n < lo || n > hi {
		return errRange
	}
	*d = T(n)
	return nil
}

func scanUnsigned[T uint8 | uint16 | uint32](r *Rows, i int, d *T, hi uint64) error {
	u, err := r.uint64(i)
	if err != nil {
		return err
	}
	if u > hi {
		return errRange
	}
	*d = T(u)
	return nil
}

func (r *Rows) scanNull(dest any) error {
	switch d := dest.(type) {
	case *any:
		*d = nil
	case *[]byte:
		*d = nil
	case *sql.RawBytes:
		*d = nil
	case sql.Scanner:
		return d.Scan(nil)
	case nil:
	default:
		rv := reflect.ValueOf(dest)
		if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Pointer {
			return errNull
		}
		rv.Elem().SetZero()
	}
	return nil
}

// scanReflect handles a pointer to a pointer, and a pointer to a type defined
// over a basic kind, such as "type Status string".
func (r *Rows) scanReflect(i int, dest any) error {
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("cannot scan into %T", dest)
	}
	target := rv.Elem()
	if target.Kind() == reflect.Pointer {
		fresh := reflect.New(target.Type().Elem())
		if err := r.scanColumn(i, fresh.Interface()); err != nil {
			return err
		}
		target.Set(fresh)
		return nil
	}
	switch target.Kind() {
	case reflect.String:
		s, err := r.string(i)
		target.SetString(s)
		return err
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := r.int64(i)
		if err == nil && target.OverflowInt(n) {
			err = errRange
		}
		target.SetInt(n)
		return err
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		u, err := r.uint64(i)
		if err == nil && target.OverflowUint(u) {
			err = errRange
		}
		target.SetUint(u)
		return err
	case reflect.Float32, reflect.Float64:
		f, err := r.float64(i)
		target.SetFloat(f)
		return err
	case reflect.Bool:
		b, err := r.bool(i)
		target.SetBool(b)
		return err
	case reflect.Slice:
		if target.Type().Elem().Kind() == reflect.Uint8 {
			text, err := r.bytes(i)
			target.SetBytes(append(make([]byte, 0, len(text)), text...))
			return err
		}
	}
	return fmt.Errorf("cannot scan into %T", dest)
}

// natural is the value as a Go value of its own type; see Scan.
func (r *Rows) natural(i int) (any, error) {
	if r.values[i] == nil {
		return nil, nil
	}
	col, v, err := r.cell(i)
	if err != nil {
		return nil, err
	}
	switch col.kind {
	case kindInt:
		return r.int64(i)
	case kindBit:
		return r.bool(i)
	case kindFloat:
		f, err := r.float64(i)
		if len(v) == 4 {
			return float32(f), err
		}
		return f, err
	case kindDate, kindTime, kindDateTime, kindDateTime2, kindDateTimeOffset:
		return r.time(i)
	case kindBinary, kindGUID:
		return append(make([]byte, 0, len(v)), v...), nil
	}
	return r.string(i)
}

// driverValue is the value as database/sql takes it from a driver: int64,
// float64, bool, time.Time, string, or []byte that aliases the read buffer.
func (r *Rows) driverValue(i int) (driver.Value, error) {
	if r.values[i] == nil {
		return nil, nil
	}
	col, v, err := r.cell(i)
	if err != nil {
		return nil, err
	}
	switch col.kind {
	case kindFloat:
		return r.float64(i)
	case kindBinary, kindGUID:
		return v, nil
	case kindDecimal, kindMoney:
		return r.text(i)
	}
	return r.natural(i)
}

// DriverValues fills dest with the current row as database/sql takes it from
// a driver, for package stdlib: int64, float64, bool, time.Time, string, or
// []byte that aliases the read buffer and is valid until the next call to
// Next.
func (r *Rows) DriverValues(dest []driver.Value) error {
	for i := range dest {
		v, err := r.driverValue(i)
		if err != nil {
			return fmt.Errorf("mssql: column %d (%s): %w", i, r.columns[i].Name, err)
		}
		dest[i] = v
	}
	return nil
}

// Values returns the current row's values as Scan into *any would.
func (r *Rows) Values() ([]any, error) {
	values := make([]any, len(r.values))
	for i := range values {
		if err := r.scanColumn(i, &values[i]); err != nil {
			return nil, err
		}
	}
	return values, nil
}

// DriverValue is column i of the current row as database/sql takes it from a
// driver; see DriverValues.
func (r *Rows) DriverValue(i int) (driver.Value, error) {
	if i < 0 || i >= len(r.values) {
		return nil, fmt.Errorf("mssql: no column %d in a result of %d", i, len(r.values))
	}
	return r.driverValue(i)
}
