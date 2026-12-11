// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/gsoultan/caduceus/internal/numtext"
	"math"
	"strconv"
	"time"
)

var errRange = errors.New("value out of range")

// The methods here read the current row's value at column i, which is not
// NULL: the caller has checked.

// cell is column i's value and the column it is read as, which for a
// sql_variant is the type the value carries.
func (r *Rows) cell(i int) (*Column, []byte, error) {
	col, v := &r.columns[i], r.values[i]
	if col.kind != kindVariant {
		return col, v, nil
	}
	return variant(v)
}

// variant reads a sql_variant: its base type, the type's properties, then
// the value.
func variant(v []byte) (*Column, []byte, error) {
	if len(v) < 2 || len(v) < 2+int(v[1]) {
		return nil, nil, errors.New("malformed sql_variant")
	}
	col := &Column{Type: v[0]}
	props, data := v[2:2+int(v[1])], v[2+int(v[1]):]
	switch col.Type {
	case typeDecimalN, typeNumericN:
		if len(props) == 2 {
			col.Precision, col.Scale = props[0], props[1]
		}
	case typeTimeN, typeDateTime2N, typeDateTimeOffN:
		if len(props) == 1 {
			col.Scale = props[0]
		}
	case typeBigVarChar, typeBigChar:
		if len(props) == 7 {
			col.collation = parseCollation(props[2:])
		}
	}
	col.Size = len(data)
	col.kind = kindOf(col)
	if col.kind == kindVariant || col.kind == kindNull {
		return nil, nil, fmt.Errorf("sql_variant of type 0x%02x", col.Type)
	}
	return col, data, nil
}

func (r *Rows) int64(i int) (int64, error) {
	col, v, err := r.cell(i)
	if err != nil {
		return 0, err
	}
	switch col.kind {
	case kindInt:
		switch len(v) {
		case 1:
			return int64(v[0]), nil
		case 2:
			return int64(int16(binary.LittleEndian.Uint16(v))), nil
		case 4:
			return int64(int32(binary.LittleEndian.Uint32(v))), nil
		case 8:
			return int64(binary.LittleEndian.Uint64(v)), nil
		}
	case kindBit:
		if len(v) == 1 {
			return int64(v[0] & 1), nil
		}
	case kindDecimal, kindMoney:
		negative, hi, lo, ok := decimalParts(v)
		scale := int(col.Scale)
		if col.kind == kindMoney {
			negative, hi, lo, ok = moneyParts(v)
			scale = 4
		}
		if ok {
			if n, ok := scaledInt(negative, hi, lo, scale); ok {
				return n, nil
			}
			return 0, fmt.Errorf("cannot read %s as an integer", appendScaledText(negative, hi, lo, scale))
		}
	case kindFloat:
		f, _ := r.float64(i)
		if f != math.Trunc(f) || f < math.MinInt64 || f >= math.MaxInt64 {
			return 0, fmt.Errorf("cannot read %v as an integer", f)
		}
		return int64(f), nil
	case kindChar, kindNChar:
		text, err := r.text(i)
		if err != nil {
			return 0, err
		}
		return numtext.ParseInt(text, 64)
	default:
		return 0, fmt.Errorf("cannot read %s as an integer", col.DatabaseTypeName())
	}
	return 0, errMalformedValue(col)
}

func appendScaledText(negative bool, hi, lo uint64, scale int) string {
	return string(appendScaled(nil, negative, hi, lo, scale))
}

func errMalformedValue(col *Column) error {
	return fmt.Errorf("malformed %s value", col.DatabaseTypeName())
}

// uint64 reads an unsigned integer, which a decimal(20,0) may hold beyond
// the range of int64.
func (r *Rows) uint64(i int) (uint64, error) {
	col, v, err := r.cell(i)
	if err != nil {
		return 0, err
	}
	if col.kind == kindDecimal {
		negative, hi, lo, ok := decimalParts(v)
		if ok && col.Scale == 0 && hi == 0 && (!negative || lo == 0) {
			return lo, nil
		}
	}
	n, err := r.int64(i)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, errRange
	}
	return uint64(n), nil
}

func (r *Rows) float64(i int) (float64, error) {
	col, v, err := r.cell(i)
	if err != nil {
		return 0, err
	}
	switch col.kind {
	case kindFloat:
		switch len(v) {
		case 4:
			return float64(math.Float32frombits(binary.LittleEndian.Uint32(v))), nil
		case 8:
			return math.Float64frombits(binary.LittleEndian.Uint64(v)), nil
		}
		return 0, errMalformedValue(col)
	case kindDecimal:
		if negative, hi, lo, ok := decimalParts(v); ok {
			return scaledFloat(negative, hi, lo, int(col.Scale)), nil
		}
		return 0, errMalformedValue(col)
	case kindMoney:
		if m, ok := money(v); ok {
			return float64(m) / 1e4, nil
		}
		return 0, errMalformedValue(col)
	case kindInt, kindBit:
		n, err := r.int64(i)
		return float64(n), err
	case kindChar, kindNChar:
		text, err := r.text(i)
		if err != nil {
			return 0, err
		}
		return numtext.ParseFloat(text, 64)
	}
	return 0, fmt.Errorf("cannot read %s as a float", col.DatabaseTypeName())
}

func (r *Rows) bool(i int) (bool, error) {
	col, v, err := r.cell(i)
	if err != nil {
		return false, err
	}
	switch col.kind {
	case kindBit:
		return len(v) == 1 && v[0]&1 != 0, nil
	case kindChar, kindNChar:
		text, err := r.text(i)
		if err != nil {
			return false, err
		}
		return strconv.ParseBool(string(text))
	}
	n, err := r.int64(i)
	return n != 0, err
}

func (r *Rows) time(i int) (time.Time, error) {
	col, v, err := r.cell(i)
	if err != nil {
		return time.Time{}, err
	}
	switch col.kind {
	case kindDateTime, kindDate, kindTime, kindDateTime2, kindDateTimeOffset:
		if t, ok := decodeTime(col, v, r.c.location); ok {
			return t, nil
		}
		return time.Time{}, errMalformedValue(col)
	case kindChar, kindNChar:
		text, err := r.text(i)
		if err != nil {
			return time.Time{}, err
		}
		return parseTime(string(text), r.c.location)
	}
	return time.Time{}, fmt.Errorf("cannot read %s as a time", col.DatabaseTypeName())
}

var timeLayouts = []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999", "2006-01-02T15:04:05.999999999", "2006-01-02"}

func parseTime(s string, loc *time.Location) (time.Time, error) {
	for _, layout := range timeLayouts {
		if t, err := time.ParseInLocation(layout, s, loc); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot read %q as a time", s)
}

// text is the value as UTF-8 text, or for binary, its bytes. The slice may
// alias the row, and is valid until the next call to Next.
func (r *Rows) text(i int) ([]byte, error) {
	col, v, err := r.cell(i)
	if err != nil {
		return nil, err
	}
	switch col.kind {
	case kindBinary:
		return v, nil
	case kindChar:
		b, err := decodeChar(v, col.collation)
		if err != nil {
			return nil, err
		}
		return b, nil
	}
	start := len(r.scratch)
	b, err := r.appendText(r.scratch, col, v)
	if err != nil {
		return nil, err
	}
	r.scratch = b
	return b[start:len(b):len(b)], nil
}

// appendText appends the text of a value that is not binary or char.
func (r *Rows) appendText(b []byte, col *Column, v []byte) ([]byte, error) {
	switch col.kind {
	case kindNChar:
		return appendUTF16(b, v), nil
	case kindInt, kindBit:
		n, err := intOf(col, v)
		if col.kind == kindBit {
			return strconv.AppendBool(b, n != 0), err
		}
		return strconv.AppendInt(b, n, 10), err
	case kindFloat:
		switch len(v) {
		case 4:
			return strconv.AppendFloat(b, float64(math.Float32frombits(binary.LittleEndian.Uint32(v))), 'g', -1, 32), nil
		case 8:
			return strconv.AppendFloat(b, math.Float64frombits(binary.LittleEndian.Uint64(v)), 'g', -1, 64), nil
		}
	case kindDecimal:
		if out, ok := appendDecimal(b, v, int(col.Scale)); ok {
			return out, nil
		}
	case kindMoney:
		if negative, hi, lo, ok := moneyParts(v); ok {
			return appendScaled(b, negative, hi, lo, 4), nil
		}
	case kindGUID:
		if len(v) == 16 {
			return appendGUID(b, v), nil
		}
	case kindDate, kindTime, kindDateTime, kindDateTime2, kindDateTimeOffset:
		if t, ok := decodeTime(col, v, r.c.location); ok {
			return t.AppendFormat(b, timeLayout(col.kind)), nil
		}
	}
	return b, errMalformedValue(col)
}

func timeLayout(k kind) string {
	switch k {
	case kindDate:
		return time.DateOnly
	case kindTime:
		return "15:04:05.9999999"
	case kindDateTimeOffset:
		return "2006-01-02 15:04:05.9999999 -07:00"
	}
	return "2006-01-02 15:04:05.9999999"
}

func intOf(col *Column, v []byte) (int64, error) {
	switch len(v) {
	case 1:
		if col.kind == kindBit {
			return int64(v[0] & 1), nil
		}
		return int64(v[0]), nil
	case 2:
		return int64(int16(binary.LittleEndian.Uint16(v))), nil
	case 4:
		return int64(int32(binary.LittleEndian.Uint32(v))), nil
	case 8:
		return int64(binary.LittleEndian.Uint64(v)), nil
	}
	return 0, errMalformedValue(col)
}

// appendGUID appends a uniqueidentifier as SQL Server writes one: its first
// three groups are little-endian on the wire.
func appendGUID(b []byte, v []byte) []byte {
	const hex = "0123456789ABCDEF"
	order := [16]int{3, 2, 1, 0, 5, 4, 7, 6, 8, 9, 10, 11, 12, 13, 14, 15}
	for n, i := range order {
		if n == 4 || n == 6 || n == 8 || n == 10 {
			b = append(b, '-')
		}
		b = append(b, hex[v[i]>>4], hex[v[i]&15])
	}
	return b
}
