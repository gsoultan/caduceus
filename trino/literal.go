// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// Decimal is a decimal number written as text, such as -12.50, which a
// query argument sends as a DECIMAL literal, keeping every digit.
type Decimal string

// Date is a date with no time, which a query argument sends as a DATE
// literal.
type Date struct {
	Year  int
	Month time.Month
	Day   int
}

// Literal writes v as a SQL literal, which is how Query sends its
// arguments:
//
//   - nil is NULL; bool is TRUE or FALSE.
//   - The integers are integer literals; the floats are DOUBLE literals,
//     NaN and the infinities included.
//   - string is a varchar literal; []byte is a varbinary literal.
//   - Decimal is a DECIMAL literal; Date is a DATE literal; time.Time is a
//     TIMESTAMP WITH TIME ZONE literal at its offset.
//   - A slice or array of these is an ARRAY.
//   - A driver.Valuer is written as the value it returns.
func Literal(v any) (string, error) {
	return literal(v, 0)
}

func literal(v any, depth int) (string, error) {
	if depth > maxTypeDepth {
		return "", fmt.Errorf("trino: an argument nests too deeply")
	}
	switch v := v.(type) {
	case nil:
		return "NULL", nil
	case bool:
		if v {
			return "TRUE", nil
		}
		return "FALSE", nil
	case int:
		return strconv.FormatInt(int64(v), 10), nil
	case int8:
		return strconv.FormatInt(int64(v), 10), nil
	case int16:
		return strconv.FormatInt(int64(v), 10), nil
	case int32:
		return strconv.FormatInt(int64(v), 10), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case uint:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint64:
		return strconv.FormatUint(v, 10), nil
	case float32:
		return double(float64(v)), nil
	case float64:
		return double(v), nil
	case string:
		return quote(v), nil
	case []byte:
		return "X'" + hex.EncodeToString(v) + "'", nil
	case Decimal:
		if !isDecimal(string(v)) {
			return "", fmt.Errorf("trino: %q is not a decimal", string(v))
		}
		return "DECIMAL '" + string(v) + "'", nil
	case json.Number:
		if !isDecimal(string(v)) {
			if _, err := strconv.ParseFloat(string(v), 64); err != nil {
				return "", fmt.Errorf("trino: %q is not a number", string(v))
			}
			return "DOUBLE '" + string(v) + "'", nil
		}
		return string(v), nil
	case Date:
		if v.Year < 1 || v.Year > 9999 || v.Month < 1 || v.Month > 12 || v.Day < 1 || v.Day > 31 {
			return "", fmt.Errorf("trino: date %d-%d-%d is out of range", v.Year, v.Month, v.Day)
		}
		return fmt.Sprintf("DATE '%04d-%02d-%02d'", v.Year, v.Month, v.Day), nil
	case time.Time:
		if y := v.Year(); y < 1 || y > 9999 {
			return "", fmt.Errorf("trino: year %d is out of range", y)
		}
		return "TIMESTAMP '" + v.Format("2006-01-02 15:04:05.000000000 -07:00") + "'", nil
	case driver.Valuer:
		inner, err := v.Value()
		if err != nil {
			return "", err
		}
		if _, again := inner.(driver.Valuer); again {
			return "", fmt.Errorf("trino: %T returns another driver.Valuer", v)
		}
		return literal(inner, depth+1)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			return "NULL", nil
		}
		var b strings.Builder
		b.WriteString("ARRAY[")
		for i := range rv.Len() {
			if i > 0 {
				b.WriteByte(',')
			}
			s, err := literal(rv.Index(i).Interface(), depth+1)
			if err != nil {
				return "", err
			}
			b.WriteString(s)
		}
		b.WriteByte(']')
		return b.String(), nil
	case reflect.Pointer:
		if rv.IsNil() {
			return "NULL", nil
		}
		return literal(rv.Elem().Interface(), depth+1)
	case reflect.String:
		return quote(rv.String()), nil
	case reflect.Bool:
		return literal(rv.Bool(), depth+1)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(rv.Uint(), 10), nil
	case reflect.Float32, reflect.Float64:
		return double(rv.Float()), nil
	}
	return "", fmt.Errorf("trino: cannot send %T as an argument", v)
}

func literals(args []any) (string, error) {
	var b strings.Builder
	for i, arg := range args {
		if i > 0 {
			b.WriteString(", ")
		}
		s, err := Literal(arg)
		if err != nil {
			return "", fmt.Errorf("trino: argument %d: %w", i+1, unwrapTrino(err))
		}
		b.WriteString(s)
	}
	return b.String(), nil
}

// unwrapTrino drops a leading "trino: " so a wrapped error says it once.
func unwrapTrino(err error) error {
	if s, ok := strings.CutPrefix(err.Error(), "trino: "); ok {
		return fmt.Errorf("%s", s)
	}
	return err
}

// quote writes a varchar literal. Trino's string literals have no escapes
// but a doubled quote, so this is all that keeps a value a value.
func quote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func double(f float64) string {
	switch {
	case math.IsNaN(f):
		return "nan()"
	case math.IsInf(f, 1):
		return "infinity()"
	case math.IsInf(f, -1):
		return "-infinity()"
	}
	return "DOUBLE '" + strconv.FormatFloat(f, 'g', -1, 64) + "'"
}

// isDecimal is an optional sign, digits, and an optional fraction.
func isDecimal(s string) bool {
	s = strings.TrimPrefix(strings.TrimPrefix(s, "-"), "+")
	whole, frac, dotted := strings.Cut(s, ".")
	if whole == "" && frac == "" {
		return false
	}
	if dotted && frac == "" && whole == "" {
		return false
	}
	for _, part := range []string{whole, frac} {
		for i := range len(part) {
			if part[i] < '0' || part[i] > '9' {
				return false
			}
		}
	}
	return true
}
