// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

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
// integer or float type, time.Time, time.Duration (for TIME) or any; a
// sql.Scanner; or a pointer to any of those pointers, which NULL sets to nil.
// A nil destination skips its column. *any receives int64, or uint64 for an
// UNSIGNED BIGINT beyond int64, float32 for FLOAT, float64 for DOUBLE,
// time.Time for the dates, string for text, DECIMAL and TIME, and []byte for
// bytes.
//
// Strings and []byte are copies; sql.RawBytes aliases the read buffer and is
// valid until the next call to Next.
func (r *Rows) Scan(dest ...any) error {
	if len(dest) != len(r.values) {
		return fmt.Errorf("mysql: Scan got %d destinations for %d columns", len(dest), len(r.values))
	}
	for i, d := range dest {
		if err := r.scanColumn(i, d); err != nil {
			return fmt.Errorf("mysql: scanning column %d (%s): %w", i, r.columns[i].Name, err)
		}
	}
	return nil
}

// ScanColumn reads column i of the current row into dest, as Scan does.
func (r *Rows) ScanColumn(i int, dest any) error {
	if i < 0 || i >= len(r.values) {
		return fmt.Errorf("mysql: no column %d in a result of %d", i, len(r.values))
	}
	return r.scanColumn(i, dest)
}

func (r *Rows) scanColumn(i int, dest any) error {
	if r.values[i] == nil {
		return r.scanNull(dest)
	}
	switch d := dest.(type) {
	case *sql.NullString:
		text, err := r.text(i, nil)
		*d = sql.NullString{String: string(text), Valid: err == nil}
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
		var b bool
		err := r.scanBool(i, &b)
		*d = sql.NullBool{Bool: b, Valid: err == nil}
		return err
	case *string:
		text, err := r.text(i, nil)
		*d = string(text)
		return err
	case *[]byte:
		text, err := r.text(i, nil)
		*d = append([]byte(nil), text...)
		return err
	case *sql.RawBytes:
		text, err := r.text(i, nil)
		*d = text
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
	case *float64:
		f, err := r.float64(i)
		*d = f
		return err
	case *float32:
		f, err := r.float64(i)
		*d = float32(f)
		return err
	case *bool:
		return r.scanBool(i, d)
	case *time.Time:
		t, err := r.time(i)
		*d = t
		return err
	case *time.Duration:
		v, err := r.duration(i)
		*d = v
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

func (r *Rows) scanBool(i int, d *bool) error {
	if r.columns[i].Type == typeBit {
		v := r.values[i]
		*d = len(v) > 0 && v[len(v)-1] != 0
		return nil
	}
	n, err := r.int64(i)
	*d = n != 0
	return err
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
		var s string
		err := r.scanColumn(i, &s)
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
		var b bool
		err := r.scanBool(i, &b)
		target.SetBool(b)
		return err
	case reflect.Slice:
		if target.Type().Elem().Kind() == reflect.Uint8 {
			text, err := r.text(i, nil)
			target.SetBytes(append([]byte(nil), text...))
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
	col := &r.columns[i]
	switch {
	case r.isInteger(i):
		if col.Unsigned() && col.Type == typeLongLong {
			u, err := r.uint64(i)
			if err == nil && u <= math.MaxInt64 {
				return int64(u), nil
			}
			return u, err
		}
		return r.int64(i)
	case col.Type == typeDouble:
		return r.float64(i)
	case col.Type == typeFloat:
		f, err := r.float64(i)
		return float32(f), err
	case r.temporal(i):
		return r.time(i)
	case col.Binary() && col.Type != typeJSON && col.Type != typeNewDecimal && col.Type != typeDecimal && col.Type != typeTime:
		text, err := r.text(i, nil)
		return append([]byte(nil), text...), err
	}
	text, err := r.text(i, nil)
	return string(text), err
}

// isInteger reports whether the column holds an integer, in either protocol.
func (r *Rows) isInteger(i int) bool { return isInteger(r.columns[i].Type) }

// driverValue is the value as database/sql takes it from a driver: int64,
// float64, time.Time, or []byte that aliases the read buffer.
func (r *Rows) driverValue(i int) (driver.Value, error) {
	if r.values[i] == nil {
		return nil, nil
	}
	col := &r.columns[i]
	switch {
	case r.isInteger(i):
		if col.Unsigned() && col.Type == typeLongLong {
			u, err := r.uint64(i)
			if err == nil && u <= math.MaxInt64 {
				return int64(u), nil
			}
			return r.text(i, nil)
		}
		return r.int64(i)
	case col.Type == typeDouble || col.Type == typeFloat:
		return r.float64(i)
	case r.temporal(i):
		return r.time(i)
	}
	return r.text(i, nil)
}

// DriverValues fills dest with the current row as database/sql takes it from
// a driver, for package stdlib: int64, float64, time.Time, or []byte that
// aliases the read buffer and is valid until the next call to Next.
func (r *Rows) DriverValues(dest []driver.Value) error {
	for i := range dest {
		v, err := r.driverValue(i)
		if err != nil {
			return fmt.Errorf("mysql: column %d (%s): %w", i, r.columns[i].Name, err)
		}
		dest[i] = v
	}
	return nil
}

// DriverValue is column i of the current row as database/sql takes it from a
// driver; see DriverValues.
func (r *Rows) DriverValue(i int) (driver.Value, error) {
	if i < 0 || i >= len(r.values) {
		return nil, fmt.Errorf("mysql: no column %d in a result of %d", i, len(r.values))
	}
	return r.driverValue(i)
}
