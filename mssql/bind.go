// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"time"
)

// binder encodes a statement's arguments as RPC parameters, and their
// declaration, the @params of sp_prepexec and sp_executesql.
type binder struct {
	decl   []byte
	params []byte
}

// bind encodes args, the location the wall time of a time.Time is written in.
func (b *binder) bind(args []any, loc *time.Location) error {
	b.decl, b.params = b.decl[:0], b.params[:0]
	for i, arg := range args {
		name := ""
		if named, ok := arg.(NamedArg); ok {
			if !validName(named.Name) {
				return fmt.Errorf("mssql: argument %d: invalid name %q", i+1, named.Name)
			}
			name, arg = named.Name, named.Value
		}
		if i > 0 {
			b.decl = append(b.decl, ',')
		}
		b.decl = append(b.decl, '@')
		if name != "" {
			b.decl = append(b.decl, name...)
		} else {
			b.decl = append(b.decl, 'p')
			b.decl = strconv.AppendInt(b.decl, int64(i+1), 10)
		}
		b.decl = append(b.decl, ' ')
		// The parameter's name goes in the declaration; on the wire they
		// are by position.
		b.params = append(b.params, 0, 0)
		if err := b.value(arg, loc); err != nil {
			return fmt.Errorf("mssql: argument %d: %w", i+1, err)
		}
	}
	return nil
}

// validName reports whether name can follow @ in a declaration unquoted.
func validName(name string) bool {
	if name == "" || len(name) > 127 {
		return false
	}
	for i := 0; i < len(name); i++ {
		ch := name[i]
		switch {
		case ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z', ch == '_', ch == '@' && i > 0, ch == '#' && i > 0, ch == '$' && i > 0:
		case ch >= '0' && ch <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

func (b *binder) value(arg any, loc *time.Location) error {
	switch v := arg.(type) {
	case nil:
		b.null()
	case int64:
		b.int(v)
	case int:
		b.int(int64(v))
	case int32:
		// An int32 is an int, as a system procedure's handle must be.
		b.decl = append(b.decl, "int"...)
		b.params = append(b.params, typeIntN, 4, 4)
		b.params = binary.LittleEndian.AppendUint32(b.params, uint32(v))
	case int16:
		b.int(int64(v))
	case int8:
		b.int(int64(v))
	case uint8:
		b.int(int64(v))
	case uint16:
		b.int(int64(v))
	case uint32:
		b.int(int64(v))
	case uint:
		b.uint(uint64(v))
	case uint64:
		b.uint(v)
	case float64:
		b.decl = append(b.decl, "float"...)
		b.params = append(b.params, typeFltN, 8, 8)
		b.params = binary.LittleEndian.AppendUint64(b.params, math.Float64bits(v))
	case float32:
		b.decl = append(b.decl, "real"...)
		b.params = append(b.params, typeFltN, 4, 4)
		b.params = binary.LittleEndian.AppendUint32(b.params, math.Float32bits(v))
	case bool:
		b.decl = append(b.decl, "bit"...)
		b.params = append(b.params, typeBitN, 1, 1, 0)
		if v {
			b.params[len(b.params)-1] = 1
		}
	case string:
		b.string(v)
	case []byte:
		b.bytes(v)
	case DateTimeOffset:
		b.decl = append(b.decl, "datetimeoffset(7)"...)
		b.params = append(b.params, typeDateTimeOffN, 7, 10)
		b.params = appendDateTimeOffset(b.params, time.Time(v))
	case time.Time:
		b.decl = append(b.decl, "datetime2(7)"...)
		b.params = append(b.params, typeDateTime2N, 7, 8)
		b.params = appendDateTime2(b.params, v, loc)
	case driver.Valuer:
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
			b.null()
			return nil
		}
		value, err := v.Value()
		if err != nil {
			return err
		}
		if _, again := value.(driver.Valuer); again {
			return fmt.Errorf("%T.Value returned a driver.Valuer", v)
		}
		return b.value(value, loc)
	default:
		return b.reflect(arg, loc)
	}
	return nil
}

func (b *binder) null() {
	b.decl = append(b.decl, "nvarchar(4000)"...)
	b.params = append(b.params, typeNVarChar, 0x40, 0x1f)
	b.params = append(b.params, collationNone[:]...)
	b.params = append(b.params, 0xff, 0xff)
}

func (b *binder) int(v int64) {
	b.decl = append(b.decl, "bigint"...)
	b.params = append(b.params, typeIntN, 8, 8)
	b.params = binary.LittleEndian.AppendUint64(b.params, uint64(v))
}

// uint binds an unsigned integer as a bigint, or beyond one as decimal(20,0).
func (b *binder) uint(v uint64) {
	if v <= math.MaxInt64 {
		b.int(int64(v))
		return
	}
	b.decl = append(b.decl, "decimal(20,0)"...)
	b.params = append(b.params, typeDecimalN, 13, 20, 0, 13, 1)
	b.params = binary.LittleEndian.AppendUint64(b.params, v)
	b.params = append(b.params, 0, 0, 0, 0)
}

func (b *binder) string(v string) {
	if 2*ucs2Len(v) <= 8000 {
		b.decl = append(b.decl, "nvarchar(4000)"...)
	} else {
		b.decl = append(b.decl, "nvarchar(max)"...)
	}
	b.params = appendNVarChar(b.params, v)
}

func (b *binder) bytes(v []byte) {
	switch {
	case v == nil:
		b.decl = append(b.decl, "varbinary(8000)"...)
		b.params = append(b.params, typeBigVarBinary, 0x40, 0x1f, 0xff, 0xff)
	case len(v) <= 8000:
		b.decl = append(b.decl, "varbinary(8000)"...)
		b.params = append(b.params, typeBigVarBinary, 0x40, 0x1f)
		b.params = binary.LittleEndian.AppendUint16(b.params, uint16(len(v)))
		b.params = append(b.params, v...)
	default:
		b.decl = append(b.decl, "varbinary(max)"...)
		b.params = append(b.params, typeBigVarBinary, 0xff, 0xff)
		b.params = binary.LittleEndian.AppendUint64(b.params, uint64(len(v)))
		b.params = binary.LittleEndian.AppendUint32(b.params, uint32(len(v)))
		b.params = append(b.params, v...)
		b.params = binary.LittleEndian.AppendUint32(b.params, 0)
	}
}

// reflect binds a pointer, which nil makes NULL, and a type defined over a
// basic kind, such as "type Status string".
func (b *binder) reflect(arg any, loc *time.Location) error {
	rv := reflect.ValueOf(arg)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			b.null()
			return nil
		}
		return b.value(rv.Elem().Interface(), loc)
	case reflect.String:
		b.string(rv.String())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		b.int(rv.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		b.uint(rv.Uint())
	case reflect.Float32, reflect.Float64:
		return b.value(rv.Float(), loc)
	case reflect.Bool:
		return b.value(rv.Bool(), loc)
	case reflect.Slice:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			b.bytes(rv.Bytes())
			return nil
		}
		fallthrough
	default:
		return fmt.Errorf("unsupported type %T", arg)
	}
	return nil
}
