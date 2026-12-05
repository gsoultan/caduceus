// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strconv"
	"strings"
)

// errSharedType is a value of a Dynamic column's SharedVariant whose type
// this driver does not read there.
var errSharedType = errors.New("clickhouse: a type the SharedVariant of a Dynamic column holds that this driver does not read")

// decodeShared decodes a value of a SharedVariant: its type, in the binary
// encoding of types, then the value as RowBinary writes it.
func decodeShared(conn *Conn, b []byte) (any, error) {
	name, rest, err := binaryType(b, 0)
	if err != nil {
		return nil, err
	}
	t, err := parseType(name)
	if err != nil {
		return nil, err
	}
	v, _, err := rowBinary(conn, t, rest, 0)
	return v, err
}

// rowBinary decodes a value of t as RowBinary writes it and returns what
// follows it. A value whose RowBinary form is its Native column of one row,
// as is every type's but those below, is read by the column decoder of its
// type.
func rowBinary(conn *Conn, t *typeInfo, b []byte, depth int) (any, []byte, error) {
	bad := fmt.Errorf("clickhouse: a value in RowBinary: %w", ErrMalformed)
	if depth > maxBinaryTypeDepth {
		return nil, nil, bad
	}
	switch t.base {
	case "LowCardinality", "SimpleAggregateFunction":
		if len(t.elems) == 0 {
			return nil, nil, bad
		}
		return rowBinary(conn, t.elems[len(t.elems)-1], b, depth+1)
	case "Nullable":
		if len(b) == 0 || len(t.elems) != 1 {
			return nil, nil, bad
		}
		if b[0] != 0 {
			return nil, b[1:], nil
		}
		return rowBinary(conn, t.elems[0], b[1:], depth+1)
	case "Array", "Map":
		n, k := binary.Uvarint(b)
		if k <= 0 || n > uint64(len(b)) || len(t.elems) == 0 {
			return nil, nil, bad
		}
		b = b[k:]
		if t.base == "Map" {
			if len(t.elems) != 2 {
				return nil, nil, bad
			}
			m := make(map[any]any, n)
			for range n {
				key, rest, err := rowBinary(conn, t.elems[0], b, depth+1)
				if err != nil {
					return nil, nil, err
				}
				val, rest, err := rowBinary(conn, t.elems[1], rest, depth+1)
				if err != nil {
					return nil, nil, err
				}
				if key == nil || !reflect.TypeOf(key).Comparable() {
					return nil, nil, fmt.Errorf("%w: a Map key of %T", errSharedType, key)
				}
				m[key], b = val, rest
			}
			return m, b, nil
		}
		out := make([]any, 0, n)
		for range n {
			v, rest, err := rowBinary(conn, t.elems[0], b, depth+1)
			if err != nil {
				return nil, nil, err
			}
			out, b = append(out, v), rest
		}
		return out, b, nil
	case "Tuple":
		out := make([]any, len(t.elems))
		for i, e := range t.elems {
			v, rest, err := rowBinary(conn, e, b, depth+1)
			if err != nil {
				return nil, nil, err
			}
			out[i], b = v, rest
		}
		return out, b, nil
	case "Variant":
		if len(b) == 0 {
			return nil, nil, bad
		}
		if b[0] == nullDiscriminator {
			return nil, b[1:], nil
		}
		if int(b[0]) >= len(t.elems) {
			return nil, nil, bad
		}
		return rowBinary(conn, t.elems[b[0]], b[1:], depth+1)
	case "Dynamic", "JSON", "Nested":
		return nil, nil, fmt.Errorf("%w: %s", errSharedType, t.text)
	}
	one := &Conn{netConn: noConn{}, buf: b, w: len(b), maxBlock: len(b) + 1, location: conn.location, zones: conn.zones}
	col, err := newColumn(one, t)
	if err != nil {
		return nil, nil, err
	}
	if err := col.prefix(one); err != nil {
		return nil, nil, err
	}
	if err := col.read(one, 1); err != nil {
		return nil, nil, err
	}
	if col.isNull(b, 0) {
		return nil, b[one.r:], nil
	}
	return col.value(b, 0), b[one.r:], nil
}

// noConn is the socket of a Conn that reads only what it was given.
type noConn struct{ net.Conn }

func (noConn) Read([]byte) (int, error) { return 0, errors.New("clickhouse: a value ends early") }
func (noConn) Close() error             { return nil }

// binaryTypes are the codes of the binary encoding of types that stand for a
// type with no arguments.
var binaryTypes = map[byte]string{
	0x00: "Nothing", 0x01: "UInt8", 0x02: "UInt16", 0x03: "UInt32", 0x04: "UInt64", 0x05: "UInt128", 0x06: "UInt256",
	0x07: "Int8", 0x08: "Int16", 0x09: "Int32", 0x0A: "Int64", 0x0B: "Int128", 0x0C: "Int256",
	0x0D: "Float32", 0x0E: "Float64", 0x0F: "Date", 0x10: "Date32", 0x11: "DateTime", 0x15: "String",
	0x1D: "UUID", 0x28: "IPv4", 0x29: "IPv6", 0x2D: "Bool", 0x31: "BFloat16", 0x32: "Time",
}

// maxBinaryTypeDepth bounds how deep a type in the binary encoding nests.
const maxBinaryTypeDepth = 32

// binaryType reads a type in ClickHouse's binary encoding of types, as a
// SharedVariant writes it, and returns its name and what follows it.
func binaryType(b []byte, depth int) (string, []byte, error) {
	bad := fmt.Errorf("clickhouse: a type in binary encoding: %w", ErrMalformed)
	if len(b) == 0 || depth > maxBinaryTypeDepth {
		return "", nil, bad
	}
	code, b := b[0], b[1:]
	if name, ok := binaryTypes[code]; ok {
		return name, b, nil
	}
	uvarint := func() (uint64, bool) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return v, true
	}
	str := func() (string, bool) {
		n, ok := uvarint()
		if !ok || n > uint64(len(b)) {
			return "", false
		}
		s := string(b[:n])
		b = b[n:]
		return s, true
	}
	nested := func() (string, bool) {
		name, rest, err := binaryType(b, depth+1)
		if err != nil {
			return "", false
		}
		b = rest
		return name, true
	}
	list := func(named bool) (string, bool) {
		n, ok := uvarint()
		if !ok || n > uint64(len(b)) {
			return "", false
		}
		parts := make([]string, 0, n)
		for range n {
			prefix := ""
			if named {
				name, ok := str()
				if !ok {
					return "", false
				}
				prefix = quoteIdent(name) + " "
			}
			t, ok := nested()
			if !ok {
				return "", false
			}
			parts = append(parts, prefix+t)
		}
		return strings.Join(parts, ", "), true
	}
	var name string
	ok := true
	switch code {
	case 0x12: // DateTime(tz)
		var tz string
		tz, ok = str()
		name = "DateTime(" + quoteString(tz) + ")"
	case 0x13, 0x14: // DateTime64(P), DateTime64(P, tz)
		if len(b) == 0 {
			return "", nil, bad
		}
		p := b[0]
		b = b[1:]
		name = "DateTime64(" + strconv.Itoa(int(p))
		if code == 0x14 {
			var tz string
			tz, ok = str()
			name += ", " + quoteString(tz)
		}
		name += ")"
	case 0x16: // FixedString(N)
		var n uint64
		n, ok = uvarint()
		name = "FixedString(" + strconv.FormatUint(n, 10) + ")"
	case 0x17, 0x18: // Enum8, Enum16
		var n uint64
		n, ok = uvarint()
		if ok && n > uint64(len(b)) {
			ok, n = false, 0
		}
		parts := make([]string, 0, n)
		for i := uint64(0); ok && i < n; i++ {
			var label string
			label, ok = str()
			width := 1
			if code == 0x18 {
				width = 2
			}
			if !ok || len(b) < width {
				ok = false
				break
			}
			var v int
			if width == 1 {
				v = int(int8(b[0]))
			} else {
				v = int(int16(binary.LittleEndian.Uint16(b)))
			}
			b = b[width:]
			parts = append(parts, quoteString(label)+" = "+strconv.Itoa(v))
		}
		name = map[byte]string{0x17: "Enum8", 0x18: "Enum16"}[code] + "(" + strings.Join(parts, ", ") + ")"
	case 0x19, 0x1A, 0x1B, 0x1C: // Decimal32..256(P, S)
		if len(b) < 2 {
			return "", nil, bad
		}
		name = fmt.Sprintf("Decimal(%d, %d)", b[0], b[1])
		b = b[2:]
	case 0x1E, 0x23, 0x26: // Array(T), Nullable(T), LowCardinality(T)
		var inner string
		inner, ok = nested()
		name = map[byte]string{0x1E: "Array", 0x23: "Nullable", 0x26: "LowCardinality"}[code] + "(" + inner + ")"
	case 0x1F, 0x20: // Tuple, named Tuple
		var inner string
		inner, ok = list(code == 0x20)
		name = "Tuple(" + inner + ")"
	case 0x27: // Map(K, V)
		var k, v string
		if k, ok = nested(); ok {
			v, ok = nested()
		}
		name = "Map(" + k + ", " + v + ")"
	case 0x2A: // Variant
		var inner string
		inner, ok = list(false)
		name = "Variant(" + inner + ")"
	case 0x34: // Time64(P)
		if len(b) == 0 {
			return "", nil, bad
		}
		name = "Time64(" + strconv.Itoa(int(b[0])) + ")"
		b = b[1:]
	case 0x22: // Interval
		if len(b) == 0 {
			return "", nil, bad
		}
		kinds := []string{"Nanosecond", "Microsecond", "Millisecond", "Second", "Minute", "Hour", "Day", "Week", "Month", "Quarter", "Year"}
		k := int(b[0])
		if k == 0x1A {
			k = 10
		}
		if k >= len(kinds) {
			return "", nil, bad
		}
		name = "Interval" + kinds[k]
		b = b[1:]
	default:
		return "", nil, fmt.Errorf("%w: code 0x%02x", errSharedType, code)
	}
	if !ok {
		return "", nil, bad
	}
	return name, b, nil
}

func quoteString(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
}

func quoteIdent(s string) string {
	return "`" + strings.NewReplacer(`\`, `\\`, "`", "\\`").Replace(s) + "`"
}

// assign writes v, a value decoded apart from any column, into dest.
func assign(dest any, v any) error {
	switch d := dest.(type) {
	case *any:
		*d = v
		return nil
	case sql.Scanner:
		return d.Scan(v)
	}
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("destination %T is not a non-nil pointer", dest)
	}
	target := rv.Elem()
	if v == nil {
		target.SetZero()
		return nil
	}
	src := reflect.ValueOf(v)
	switch {
	case src.Type().AssignableTo(target.Type()):
		target.Set(src)
	case src.Type().ConvertibleTo(target.Type()) && src.Kind() != reflect.String && target.Kind() != reflect.String:
		target.Set(src.Convert(target.Type()))
	case target.Kind() == reflect.String:
		target.SetString(fmt.Sprint(v))
	default:
		return fmt.Errorf("cannot scan %T into %s", v, target.Type())
	}
	return nil
}
