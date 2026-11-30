// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"time"
)

// binder writes the arguments of a COM_STMT_EXECUTE: their types into one
// slice and their values into another, which the command then joins.
type binder struct {
	types  []byte
	values []byte
	nulls  []byte
	loc    *time.Location
}

func (b *binder) reset(n int, loc *time.Location) {
	b.types = b.types[:0]
	b.values = b.values[:0]
	b.nulls = append(b.nulls[:0], make([]byte, (n+7)/8)...)
	b.loc = loc
}

func (b *binder) typ(t byte, unsigned bool) {
	flag := byte(0)
	if unsigned {
		flag = 0x80
	}
	b.types = append(b.types, t, flag)
}

func (b *binder) null(i int) {
	b.nulls[i/8] |= 1 << (i % 8)
	b.typ(typeNull, false)
}

// bind writes argument i.
func (b *binder) bind(i int, arg any) error {
	switch v := arg.(type) {
	case nil:
		b.null(i)
	case int64:
		b.int(v)
	case int:
		b.int(int64(v))
	case int32:
		b.int(int64(v))
	case int16:
		b.int(int64(v))
	case int8:
		b.int(int64(v))
	case uint64:
		b.uint(v)
	case uint:
		b.uint(uint64(v))
	case uint32:
		b.uint(uint64(v))
	case uint16:
		b.uint(uint64(v))
	case uint8:
		b.uint(uint64(v))
	case float64:
		b.typ(typeDouble, false)
		b.values = binary.LittleEndian.AppendUint64(b.values, math.Float64bits(v))
	case float32:
		b.typ(typeFloat, false)
		b.values = binary.LittleEndian.AppendUint32(b.values, math.Float32bits(v))
	case bool:
		b.typ(typeTiny, false)
		b.values = append(b.values, boolByte(v))
	case string:
		b.typ(typeString, false)
		b.values = appendLenencString(b.values, v)
	case []byte:
		if v == nil {
			b.null(i)
			return nil
		}
		b.typ(typeString, false)
		b.values = appendLenencBytes(b.values, v)
	case time.Time:
		b.typ(typeDateTime, false)
		b.values = appendDateTime(b.values, v.In(b.loc))
	case time.Duration:
		b.typ(typeTime, false)
		b.values = appendDuration(b.values, v)
	case driver.Valuer:
		return b.valuer(i, v)
	default:
		return b.reflected(i, arg)
	}
	return nil
}

func (b *binder) int(v int64) {
	b.typ(typeLongLong, false)
	b.values = binary.LittleEndian.AppendUint64(b.values, uint64(v))
}

func (b *binder) uint(v uint64) {
	b.typ(typeLongLong, true)
	b.values = binary.LittleEndian.AppendUint64(b.values, v)
}

func boolByte(v bool) byte {
	if v {
		return 1
	}
	return 0
}

// valuer binds what a driver.Valuer returns, and NULL for a nil pointer that
// implements it on its value, as database/sql does.
func (b *binder) valuer(i int, v driver.Valuer) error {
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
		b.null(i)
		return nil
	}
	value, err := v.Value()
	if err != nil {
		return fmt.Errorf("mysql: argument %d: %w", i+1, err)
	}
	if _, again := value.(driver.Valuer); again {
		return fmt.Errorf("mysql: argument %d: Value returned another Valuer", i+1)
	}
	return b.bind(i, value)
}

// reflected binds a pointer, or a type defined over a basic kind, such as
// "type Status string".
func (b *binder) reflected(i int, arg any) error {
	rv := reflect.ValueOf(arg)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			b.null(i)
			return nil
		}
		return b.bind(i, rv.Elem().Interface())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		b.int(rv.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		b.uint(rv.Uint())
	case reflect.Float32, reflect.Float64:
		return b.bind(i, rv.Float())
	case reflect.Bool:
		return b.bind(i, rv.Bool())
	case reflect.String:
		return b.bind(i, rv.String())
	case reflect.Slice:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			return b.bind(i, rv.Bytes())
		}
		fallthrough
	default:
		return fmt.Errorf("mysql: argument %d: unsupported type %T", i+1, arg)
	}
	return nil
}

// appendDateTime writes a DATETIME in the binary protocol's shortest form.
func appendDateTime(b []byte, t time.Time) []byte {
	if t.IsZero() {
		return append(b, 0)
	}
	year, month, day := t.Date()
	hour, minute, sec := t.Clock()
	micro := t.Nanosecond() / 1000
	n := byte(4)
	switch {
	case micro != 0:
		n = 11
	case hour|minute|sec != 0:
		n = 7
	}
	b = append(b, n)
	b = binary.LittleEndian.AppendUint16(b, uint16(year))
	b = append(b, byte(month), byte(day))
	if n == 4 {
		return b
	}
	b = append(b, byte(hour), byte(minute), byte(sec))
	if n == 11 {
		b = binary.LittleEndian.AppendUint32(b, uint32(micro))
	}
	return b
}

// appendDuration writes a TIME: a sign, days, hours, minutes, seconds and
// microseconds.
func appendDuration(b []byte, d time.Duration) []byte {
	if d == 0 {
		return append(b, 0)
	}
	negative := byte(0)
	if d < 0 {
		negative, d = 1, -d
	}
	micro := uint32(d % time.Second / time.Microsecond)
	secs := int64(d / time.Second)
	days := uint32(secs / 86400)
	secs %= 86400
	if micro != 0 {
		b = append(b, 12)
	} else {
		b = append(b, 8)
	}
	b = append(b, negative)
	b = binary.LittleEndian.AppendUint32(b, days)
	b = append(b, byte(secs/3600), byte(secs%3600/60), byte(secs%60))
	if micro != 0 {
		b = binary.LittleEndian.AppendUint32(b, micro)
	}
	return b
}
