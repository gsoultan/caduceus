// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"database/sql/driver"
	"math"
	"math/big"
	"net/netip"
	"reflect"
	"strconv"
	"time"
)

// appendParamText appends v as the text the server parses a parameter of
// its type from, and returns that type, or "" for a value that cannot be a
// parameter. The text is the type's escaped text format: a String's tabs,
// newlines and backslashes escaped.
func appendParamText(b []byte, v any) (string, []byte) {
	switch x := v.(type) {
	case nil:
		return "Nullable(String)", append(b, '\\', 'N')
	case string:
		return "String", appendEscaped(b, x)
	case []byte:
		if x == nil {
			return "Nullable(String)", append(b, '\\', 'N')
		}
		return "String", appendEscaped(b, string(x))
	case int:
		return "Int64", strconv.AppendInt(b, int64(x), 10)
	case int64:
		return "Int64", strconv.AppendInt(b, x, 10)
	case int32:
		return "Int64", strconv.AppendInt(b, int64(x), 10)
	case int16:
		return "Int64", strconv.AppendInt(b, int64(x), 10)
	case int8:
		return "Int64", strconv.AppendInt(b, int64(x), 10)
	case uint:
		return "UInt64", strconv.AppendUint(b, uint64(x), 10)
	case uint64:
		return "UInt64", strconv.AppendUint(b, x, 10)
	case uint32:
		return "UInt64", strconv.AppendUint(b, uint64(x), 10)
	case uint16:
		return "UInt64", strconv.AppendUint(b, uint64(x), 10)
	case uint8:
		return "UInt64", strconv.AppendUint(b, uint64(x), 10)
	case float64:
		return "Float64", appendFloatText(b, x)
	case float32:
		return "Float64", appendFloatText(b, float64(x))
	case bool:
		return "Bool", strconv.AppendBool(b, x)
	case time.Time:
		return "DateTime64(9, 'UTC')", x.UTC().AppendFormat(b, "2006-01-02 15:04:05.000000000")
	case time.Duration:
		return "Int64", strconv.AppendInt(b, int64(x), 10)
	case netip.Addr:
		if x.Is4() {
			return "IPv4", x.AppendTo(b)
		}
		return "IPv6", x.AppendTo(b)
	case *big.Int:
		if x == nil {
			return "Nullable(Int256)", append(b, '\\', 'N')
		}
		return "Int256", x.Append(b, 10)
	case [16]byte:
		return "UUID", append(b, formatUUID(x)...)
	case driver.Valuer:
		return appendValuer(b, x)
	}
	return appendReflect(b, reflect.ValueOf(v))
}

func appendValuer(b []byte, v driver.Valuer) (string, []byte) {
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
		return "Nullable(String)", append(b, '\\', 'N')
	}
	value, err := v.Value()
	if err != nil {
		return "", b
	}
	if _, ok := value.(driver.Valuer); ok {
		return "", b
	}
	return appendParamText(b, value)
}

// appendReflect handles named types of the basic kinds, pointers and slices.
func appendReflect(b []byte, rv reflect.Value) (string, []byte) {
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			typ, _ := appendParamText(nil, reflect.Zero(rv.Type().Elem()).Interface())
			if typ == "" {
				return "", b
			}
			return "Nullable(" + typ + ")", append(b, '\\', 'N')
		}
		return appendParamText(b, rv.Elem().Interface())
	case reflect.String:
		return appendParamText(b, rv.String())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return appendParamText(b, rv.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return appendParamText(b, rv.Uint())
	case reflect.Float32, reflect.Float64:
		return appendParamText(b, rv.Float())
	case reflect.Bool:
		return appendParamText(b, rv.Bool())
	case reflect.Slice, reflect.Array:
		return appendArrayText(b, rv)
	}
	return "", b
}

// appendArrayText appends a slice as an Array's text, [1,2] or ['a','b'],
// whose elements are in the quoted text format.
func appendArrayText(b []byte, rv reflect.Value) (string, []byte) {
	elemType, _ := appendParamText(nil, reflect.Zero(rv.Type().Elem()).Interface())
	if elemType == "" || elemType == "Nullable(String)" && rv.Type().Elem().Kind() == reflect.Interface {
		return "", b
	}
	b = append(b, '[')
	for i := range rv.Len() {
		if i > 0 {
			b = append(b, ',')
		}
		var text []byte
		var typ string
		typ, text = appendParamText(nil, rv.Index(i).Interface())
		if typ == "" {
			return "", b
		}
		b = appendQuotedText(b, typ, text)
	}
	return "Array(" + elemType + ")", append(b, ']')
}

// appendQuotedText appends an element's text as an Array holds it: a
// number as it is, anything else quoted.
func appendQuotedText(b []byte, typ string, text []byte) []byte {
	switch typ {
	case "Int64", "UInt64", "Float64", "Bool", "Int256":
		return append(b, text...)
	}
	if len(text) == 2 && text[0] == '\\' && text[1] == 'N' {
		return append(b, "NULL"...)
	}
	if typ[0] == 'A' { // a nested Array
		return append(b, text...)
	}
	b = append(b, '\'')
	for i := 0; i < len(text); i++ {
		c := text[i]
		if c == '\\' && i+1 < len(text) {
			// Already escaped as the escaped format escapes it.
			b = append(b, c, text[i+1])
			i++
			continue
		}
		if c == '\'' {
			b = append(b, '\\')
		}
		b = append(b, c)
	}
	return append(b, '\'')
}

// appendEscaped appends s in the escaped text format.
func appendEscaped(b []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\':
			b = append(b, '\\', '\\')
		case '\t':
			b = append(b, '\\', 't')
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case 0:
			b = append(b, '\\', '0')
		default:
			b = append(b, c)
		}
	}
	return b
}

func appendFloatText(b []byte, f float64) []byte {
	switch {
	case math.IsNaN(f):
		return append(b, "nan"...)
	case math.IsInf(f, 1):
		return append(b, "inf"...)
	case math.IsInf(f, -1):
		return append(b, "-inf"...)
	}
	return strconv.AppendFloat(b, f, 'g', -1, 64)
}
