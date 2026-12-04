// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"time"
)

// ErrNoRows is what Row.Scan returns when the query returned no row.
var ErrNoRows = sql.ErrNoRows

// Rows is the result of a query. Rows are fetched in batches as Next needs
// them; Close releases the server's cursor.
type Rows struct {
	cur    *cursor
	ctx    context.Context
	row    []any
	err    error
	closed bool
}

// Columns describes the result's columns.
func (r *Rows) Columns() []Column { return r.cur.columns }

// Err returns the error that ended Next, if any.
func (r *Rows) Err() error { return r.err }

// Next moves to the next row, fetching more from the server when needed.
func (r *Rows) Next() bool {
	if r.closed {
		return false
	}
	cur := r.cur
	for len(cur.rows) == 0 {
		if !cur.more {
			r.Close()
			return false
		}
		err := cur.c.call(r.ctx, cur.fetch)
		if err != nil {
			r.err = err
			r.Close()
			return false
		}
	}
	r.row = cur.rows[0]
	cur.rows[0] = nil
	cur.rows = cur.rows[1:]
	return true
}

// Values returns the current row's values: string for text, []byte for
// RAW and BLOB, int64 or Number for NUMBER, float64 and float32 for the
// binary floats, time.Time for dates and timestamps, time.Duration and
// IntervalYM for intervals, bool for BOOLEAN, nil for NULL.
func (r *Rows) Values() ([]any, error) {
	if r.row == nil {
		return nil, errors.New("oracle: Values called without a row")
	}
	return append([]any(nil), r.row...), nil
}

// Scan reads the current row into dest, one destination for each column.
// A destination is a pointer to a string, []byte, an integer or float type,
// bool, time.Time, time.Duration, Number, IntervalYM, *big.Int, *big.Rat or
// any; a sql.Scanner; or a pointer to one of those pointers, which NULL sets
// to nil. A nil destination skips its column.
func (r *Rows) Scan(dest ...any) error {
	if r.row == nil {
		return errors.New("oracle: Scan called without a row")
	}
	if len(dest) != len(r.row) {
		return fmt.Errorf("oracle: Scan got %d destinations for %d columns", len(dest), len(r.row))
	}
	for i, d := range dest {
		if d == nil {
			continue
		}
		if err := assign(d, r.row[i]); err != nil {
			return fmt.Errorf("oracle: scanning column %d (%s): %w", i, r.cur.columns[i].Name, err)
		}
	}
	return nil
}

// Close releases the cursor. It is safe to call more than once.
func (r *Rows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.cur.rows = nil
	c := r.cur.c
	c.mu.Lock()
	r.cur.release()
	c.mu.Unlock()
	return nil
}

// Row is the first row of a query.
type Row struct {
	rows *Rows
	err  error
}

// Scan reads the row as Rows.Scan does; with no row it returns ErrNoRows.
func (r *Row) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	defer r.rows.Close()
	if !r.rows.Next() {
		if r.rows.err != nil {
			return r.rows.err
		}
		return ErrNoRows
	}
	return r.rows.Scan(dest...)
}

var errNull = errors.New("NULL into a type that cannot hold it; scan into a pointer or a sql.Null type")

// assign stores a column's natural value in a destination.
func assign(dest any, v any) error {
	if s, ok := dest.(sql.Scanner); ok {
		if n, ok := v.(Number); ok {
			return s.Scan(string(n))
		}
		if f, ok := v.(float32); ok {
			return s.Scan(float64(f))
		}
		if d, ok := v.(time.Duration); ok {
			return s.Scan(int64(d))
		}
		if iv, ok := v.(IntervalYM); ok {
			return s.Scan(iv.String())
		}
		return s.Scan(v)
	}
	if v == nil {
		switch d := dest.(type) {
		case *any:
			*d = nil
			return nil
		case *[]byte:
			*d = nil
			return nil
		}
		rv := reflect.ValueOf(dest)
		if rv.Kind() == reflect.Pointer && !rv.IsNil() && rv.Elem().Kind() == reflect.Pointer {
			rv.Elem().Set(reflect.Zero(rv.Elem().Type()))
			return nil
		}
		return errNull
	}
	switch d := dest.(type) {
	case *any:
		*d = v
		return nil
	case *string:
		switch x := v.(type) {
		case string:
			*d = x
		case []byte:
			*d = string(x)
		case time.Time:
			*d = x.Format(time.RFC3339Nano)
		default:
			*d = fmt.Sprint(x)
		}
		return nil
	case *[]byte:
		switch x := v.(type) {
		case []byte:
			*d = append([]byte(nil), x...)
		case string:
			*d = []byte(x)
		default:
			*d = []byte(fmt.Sprint(x))
		}
		return nil
	case *Number:
		switch x := v.(type) {
		case Number:
			*d = x
		case int64:
			*d = Number(strconv.FormatInt(x, 10))
		case float64:
			*d = Number(strconv.FormatFloat(x, 'g', -1, 64))
		case float32:
			*d = Number(strconv.FormatFloat(float64(x), 'g', -1, 32))
		case string:
			*d = Number(x)
		default:
			return fmt.Errorf("cannot scan %T into Number", v)
		}
		return nil
	case *time.Time:
		x, ok := v.(time.Time)
		if !ok {
			return fmt.Errorf("cannot scan %T into time.Time", v)
		}
		*d = x
		return nil
	case *time.Duration:
		x, ok := v.(time.Duration)
		if !ok {
			return fmt.Errorf("cannot scan %T into time.Duration", v)
		}
		*d = x
		return nil
	case *IntervalYM:
		x, ok := v.(IntervalYM)
		if !ok {
			return fmt.Errorf("cannot scan %T into IntervalYM", v)
		}
		*d = x
		return nil
	case *bool:
		switch x := v.(type) {
		case bool:
			*d = x
		case int64:
			*d = x != 0
		case string:
			b, err := strconv.ParseBool(x)
			if err != nil {
				return err
			}
			*d = b
		default:
			return fmt.Errorf("cannot scan %T into bool", v)
		}
		return nil
	case *float64:
		f, err := toFloat(v)
		*d = f
		return err
	case *float32:
		f, err := toFloat(v)
		*d = float32(f)
		return err
	case *big.Int:
		s, err := numberText(v)
		if err != nil {
			return err
		}
		if _, ok := d.SetString(s, 10); !ok {
			return fmt.Errorf("cannot scan %s into *big.Int", s)
		}
		return nil
	case *big.Rat:
		s, err := numberText(v)
		if err != nil {
			return err
		}
		if _, ok := d.SetString(s); !ok {
			return fmt.Errorf("cannot scan %s into *big.Rat", s)
		}
		return nil
	}
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("destination %T is not a non-nil pointer", dest)
	}
	e := rv.Elem()
	switch e.Kind() {
	case reflect.Pointer:
		n := reflect.New(e.Type().Elem())
		if err := assign(n.Interface(), v); err != nil {
			return err
		}
		e.Set(n)
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		i, err := toInt(v)
		if err != nil {
			return err
		}
		if e.OverflowInt(i) {
			return fmt.Errorf("%d overflows %s", i, e.Type())
		}
		e.SetInt(i)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		s, err := numberText(v)
		if err != nil {
			return err
		}
		u, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return fmt.Errorf("cannot scan %s into %s", s, e.Type())
		}
		if e.OverflowUint(u) {
			return fmt.Errorf("%d overflows %s", u, e.Type())
		}
		e.SetUint(u)
		return nil
	case reflect.String:
		var s string
		if err := assign(&s, v); err != nil {
			return err
		}
		e.SetString(s)
		return nil
	case reflect.Float32, reflect.Float64:
		f, err := toFloat(v)
		if err != nil {
			return err
		}
		e.SetFloat(f)
		return nil
	case reflect.Bool:
		var b bool
		if err := assign(&b, v); err != nil {
			return err
		}
		e.SetBool(b)
		return nil
	}
	return fmt.Errorf("cannot scan %T into %T", v, dest)
}

func numberText(v any) (string, error) {
	switch x := v.(type) {
	case int64:
		return strconv.FormatInt(x, 10), nil
	case Number:
		return string(x), nil
	case string:
		return x, nil
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), nil
	case float32:
		return strconv.FormatFloat(float64(x), 'f', -1, 32), nil
	case bool:
		if x {
			return "1", nil
		}
		return "0", nil
	}
	return "", fmt.Errorf("cannot scan %T into a number", v)
}

func toInt(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	case float64:
		if x != math.Trunc(x) || x > math.MaxInt64 || x < math.MinInt64 {
			return 0, fmt.Errorf("cannot scan %v into an integer", x)
		}
		return int64(x), nil
	case time.Duration:
		return int64(x), nil
	}
	s, err := numberText(v)
	if err != nil {
		return 0, err
	}
	i, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("cannot scan %s into an integer", s)
	}
	return i, nil
}

func toFloat(v any) (float64, error) {
	switch x := v.(type) {
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case int64:
		return float64(x), nil
	}
	s, err := numberText(v)
	if err != nil {
		return 0, err
	}
	return strconv.ParseFloat(s, 64)
}
