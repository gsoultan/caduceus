// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"database/sql/driver"
	"encoding"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"net"
	"reflect"
	"strconv"
	"time"
)

// Encode appends arg as a parameter of type oid, the type the server resolved
// for it, and reports the format it used. A NULL appends nothing and reports
// null; the caller writes the -1 length.
//
// Integers, floats, booleans, bytea, uuid and the date and time types are
// sent in binary, which the server reads without parsing. Everything else is
// sent as text, which the server parses with the type's own input function, so
// a string is accepted wherever PostgreSQL would accept it as a literal — for a
// bytea that means its hex form, \x0102, as in SQL.
//
// arg may also be a BinaryParam, which writes itself in binary, a Valuer or a
// database/sql driver.Valuer, an
// encoding.TextMarshaler, a pointer (nil
// is NULL), a named type of a basic kind, a slice for an array type, and for
// json and jsonb any value encoding/json can marshal.
func Encode(dst []byte, oid uint32, arg any) ([]byte, int16, bool, error) {
	switch v := arg.(type) {
	case nil:
		return dst, 0, true, nil
	case string:
		return append(dst, v...), 0, false, nil
	case []byte:
		return encodeBytes(dst, oid, v)
	case int64:
		return encodeInt(dst, oid, v, arg)
	case int:
		return encodeInt(dst, oid, int64(v), arg)
	case int32:
		return encodeInt(dst, oid, int64(v), arg)
	case int16:
		return encodeInt(dst, oid, int64(v), arg)
	case int8:
		return encodeInt(dst, oid, int64(v), arg)
	case uint8:
		return encodeInt(dst, oid, int64(v), arg)
	case uint16:
		return encodeInt(dst, oid, int64(v), arg)
	case uint32:
		return encodeInt(dst, oid, int64(v), arg)
	case uint64:
		if v > math.MaxInt64 {
			return encodeText(dst, strconv.FormatUint(v, 10))
		}
		return encodeInt(dst, oid, int64(v), arg)
	case uint:
		if uint64(v) > math.MaxInt64 {
			return encodeText(dst, strconv.FormatUint(uint64(v), 10))
		}
		return encodeInt(dst, oid, int64(v), arg)
	case float64:
		return encodeFloat(dst, oid, v)
	case float32:
		return encodeFloat(dst, oid, float64(v))
	case bool:
		return encodeBool(dst, oid, v)
	case time.Time:
		return encodeTime(dst, oid, v)
	case time.Duration:
		return encodeDuration(dst, oid, v)
	case [16]byte:
		if oid == UUID {
			return append(dst, v[:]...), 1, false, nil
		}
		return encodeText(dst, formatUUID(v[:]))
	case json.RawMessage:
		if v == nil {
			return dst, 0, true, nil
		}
		return append(dst, v...), 0, false, nil
	case []int64, []int32, []float64, []bool, [][16]byte, []string:
		if out, format, null, ok, err := encodeSlice(dst, oid, arg); ok {
			return out, format, null, err
		}
	case *string, *int64, *int32, *int16, *int, *float64, *bool, *time.Time, *[16]byte, *[]byte:
		out, format, null, _, err := encodePointer(dst, oid, arg)
		return out, format, null, err
	case BinaryParam:
		if isNilPointer(arg) {
			return dst, 1, true, nil
		}
		start := len(dst)
		out, null, err := v.AppendBinaryParam(dst, oid)
		if err != nil || null {
			return dst[:start], 1, null, err
		}
		return out, 1, false, nil
	case columnEncoder:
		if isNilPointer(arg) {
			return dst, 0, true, nil
		}
		dst, null, err := v.encodeColumn(dst, oid)
		return dst, 0, null, err
	case Valuer:
		return encodeValuer(dst, oid, v, v.Value)
	case driver.Valuer:
		// Its Value returns a driver.Value, a type of its own, so it is not a
		// Valuer. Without this case an sql.NullString reached the reflection
		// path and the server as JSON.
		return encodeValuer(dst, oid, v, func() (any, error) { return v.Value() })
	case net.HardwareAddr:
		if v == nil {
			return dst, 0, true, nil
		}
		return encodeText(dst, v.String())
	case *net.IPNet:
		if v == nil {
			return dst, 0, true, nil
		}
		return encodeText(dst, v.String())
	case *big.Rat:
		if v == nil {
			return dst, 0, true, nil
		}
		dst, err := exactDecimal(dst, v)
		return dst, 0, false, err
	case encoding.TextMarshaler:
		if isNilPointer(arg) {
			return dst, 0, true, nil
		}
		text, err := v.MarshalText()
		if err != nil {
			return dst, 0, false, err
		}
		return append(dst, text...), 0, false, nil
	}
	return encodeReflect(dst, oid, arg)
}

func encodeText(dst []byte, text string) ([]byte, int16, bool, error) {
	return append(dst, text...), 0, false, nil
}

func encodeBytes(dst []byte, oid uint32, v []byte) ([]byte, int16, bool, error) {
	if v == nil {
		return dst, 0, true, nil
	}
	switch {
	case oid == Bytea:
		return append(dst, v...), 1, false, nil
	case oid == UUID && len(v) == 16:
		return append(dst, v...), 1, false, nil
	case oid == 0 || oid == Unknown:
		// No type to go by. bytea's hex form is what every bytea accepts.
		dst = append(dst, `\x`...)
		return hex.AppendEncode(dst, v), 0, false, nil
	}
	return append(dst, v...), 0, false, nil
}

func encodeInt(dst []byte, oid uint32, n int64, arg any) ([]byte, int16, bool, error) {
	switch oid {
	case Int8:
		return binary.BigEndian.AppendUint64(dst, uint64(n)), 1, false, nil
	case Int4, OID:
		if (oid == Int4 && (n < math.MinInt32 || n > math.MaxInt32)) || (oid == OID && (n < 0 || n > math.MaxUint32)) {
			return dst, 0, false, fmt.Errorf("%w: %v as type %d", ErrOverflow, arg, oid)
		}
		return binary.BigEndian.AppendUint32(dst, uint32(n)), 1, false, nil
	case Int2:
		if n < math.MinInt16 || n > math.MaxInt16 {
			return dst, 0, false, fmt.Errorf("%w: %v as type %d", ErrOverflow, arg, oid)
		}
		return binary.BigEndian.AppendUint16(dst, uint16(n)), 1, false, nil
	case Float8:
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(float64(n))), 1, false, nil
	case Float4:
		return binary.BigEndian.AppendUint32(dst, math.Float32bits(float32(n))), 1, false, nil
	}
	return strconv.AppendInt(dst, n, 10), 0, false, nil
}

func encodeFloat(dst []byte, oid uint32, f float64) ([]byte, int16, bool, error) {
	switch oid {
	case Float8:
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(f)), 1, false, nil
	case Float4:
		// A finite value too large for a real would arrive as infinity.
		narrow := float32(f)
		if math.IsInf(float64(narrow), 0) && !math.IsInf(f, 0) {
			return dst, 0, false, fmt.Errorf("%w: %v as type %d", ErrOverflow, f, oid)
		}
		return binary.BigEndian.AppendUint32(dst, math.Float32bits(narrow)), 1, false, nil
	case Int2, Int4, Int8:
		if f == math.Trunc(f) && f >= math.MinInt64 && f < math.MaxInt64 {
			return encodeInt(dst, oid, int64(f), f)
		}
	}
	return append(dst, formatFloat(f)...), 0, false, nil
}

func encodeBool(dst []byte, oid uint32, b bool) ([]byte, int16, bool, error) {
	if oid == Bool {
		if b {
			return append(dst, 1), 1, false, nil
		}
		return append(dst, 0), 1, false, nil
	}
	return strconv.AppendBool(dst, b), 0, false, nil
}

// encodeTime sends a timestamptz as the instant, and a timestamp or date as the
// wall clock in the time's own zone, which is what writing it as a literal
// would have meant.
func encodeTime(dst []byte, oid uint32, t time.Time) ([]byte, int16, bool, error) {
	switch oid {
	case Timestamptz:
		return appendMicros(dst, oid, t)
	case Timestamp:
		wall := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
		return appendMicros(dst, oid, wall)
	case Date:
		midnight := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
		days := (midnight.Unix() - postgresEpochSeconds) / 86400
		if days < minDateDays || days >= endDateDays {
			return dst, 0, false, fmt.Errorf("%w: %v as type %d", ErrOverflow, t, oid)
		}
		return binary.BigEndian.AppendUint32(dst, uint32(int32(days))), 1, false, nil
	}
	return t.AppendFormat(dst, "2006-01-02 15:04:05.999999999Z07:00"), 0, false, nil
}

// appendMicros appends t as a binary timestamp, the microseconds since
// PostgreSQL's epoch, or refuses a time outside the range the server holds.
func appendMicros(dst []byte, oid uint32, t time.Time) ([]byte, int16, bool, error) {
	seconds := t.Unix() - postgresEpochSeconds
	if seconds < minTimestampSeconds || seconds >= endTimestampSeconds {
		return dst, 0, false, fmt.Errorf("%w: %v as type %d", ErrOverflow, t, oid)
	}
	micros := seconds*1_000_000 + int64(t.Nanosecond()/1000)
	return binary.BigEndian.AppendUint64(dst, uint64(micros)), 1, false, nil
}

func encodeDuration(dst []byte, oid uint32, d time.Duration) ([]byte, int16, bool, error) {
	if oid == Interval {
		dst = binary.BigEndian.AppendUint64(dst, uint64(d.Microseconds()))
		return binary.BigEndian.AppendUint64(dst, 0), 1, false, nil
	}
	if oid == Int8 || oid == Int4 || oid == Int2 {
		return encodeInt(dst, oid, int64(d), d)
	}
	dst = strconv.AppendInt(dst, d.Microseconds(), 10)
	return append(dst, " microseconds"...), 0, false, nil
}

func encodeValuer(dst []byte, oid uint32, valuer any, valueOf func() (any, error)) ([]byte, int16, bool, error) {
	// A nil pointer whose Value method has a value receiver would panic when
	// called, so it is NULL.
	if isNilPointer(valuer) {
		return dst, 0, true, nil
	}
	value, err := valueOf()
	if err != nil {
		return dst, 0, false, err
	}
	if isValuer(value) {
		return dst, 0, false, fmt.Errorf("caduceus/codec: %T.Value returned another Valuer", valuer)
	}
	return Encode(dst, oid, value)
}

// isValuer reports whether value supplies its own value, as either kind of
// Valuer does.
func isValuer(value any) bool {
	switch value.(type) {
	case Valuer, driver.Valuer:
		return true
	}
	return false
}

func isNilPointer(arg any) bool {
	v := reflect.ValueOf(arg)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// encodeReflect handles pointers, named basic types, slices for arrays, and
// json values.
func encodeReflect(dst []byte, oid uint32, arg any) ([]byte, int16, bool, error) {
	v := reflect.ValueOf(arg)
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return dst, 0, true, nil
		}
		return Encode(dst, oid, v.Elem().Interface())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return encodeInt(dst, oid, v.Int(), arg)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return Encode(dst, oid, v.Uint())
	case reflect.Float32, reflect.Float64:
		return encodeFloat(dst, oid, v.Float())
	case reflect.Bool:
		return encodeBool(dst, oid, v.Bool())
	case reflect.String:
		return Encode(dst, oid, v.String())
	}
	if oid == JSON || oid == JSONB {
		encoded, err := json.Marshal(arg)
		return append(dst, encoded...), 0, false, err
	}
	if v.Kind() == reflect.Slice || v.Kind() == reflect.Array {
		if v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8 {
			return encodeBytes(dst, oid, v.Bytes())
		}
		if v.Kind() == reflect.Slice && v.IsNil() {
			return dst, 0, true, nil
		}
		return encodeArray(dst, oid, v)
	}
	if v.Kind() == reflect.Map || v.Kind() == reflect.Struct {
		encoded, err := json.Marshal(arg)
		return append(dst, encoded...), 0, false, err
	}
	return dst, 0, false, errEncode(oid, arg)
}
