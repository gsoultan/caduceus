// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"time"
)

// The methods here read the current row's value at column i, in either
// protocol. The value is not NULL: the caller has checked.

func (r *Rows) integer(i int) bool {
	return r.binary && isInteger(r.columns[i].Type)
}

// int64 reads an integer. An UNSIGNED BIGINT beyond the range of int64 is an
// error.
func (r *Rows) int64(i int) (int64, error) {
	if !r.integer(i) {
		return r.parsedInt(i)
	}
	v, col := r.values[i], &r.columns[i]
	unsigned := col.Unsigned()
	switch len(v) {
	case 1:
		if unsigned {
			return int64(v[0]), nil
		}
		return int64(int8(v[0])), nil
	case 2:
		u := binary.LittleEndian.Uint16(v)
		if unsigned || col.Type == typeYear {
			return int64(u), nil
		}
		return int64(int16(u)), nil
	case 4:
		u := binary.LittleEndian.Uint32(v)
		if unsigned {
			return int64(u), nil
		}
		return int64(int32(u)), nil
	}
	u := binary.LittleEndian.Uint64(v)
	if unsigned && u > math.MaxInt64 {
		return 0, errRange
	}
	return int64(u), nil
}

func (r *Rows) parsedInt(i int) (int64, error) {
	if t := r.columns[i].Type; r.binary && (t == typeDouble || t == typeFloat) {
		return r.integralFloat(i)
	}
	if r.columns[i].Type == typeBit {
		u := bits(r.values[i])
		if u > math.MaxInt64 {
			return 0, errRange
		}
		return int64(u), nil
	}
	if r.binary && r.columns[i].Type != typeNewDecimal && r.columns[i].Type != typeDecimal && !r.stringType(i) {
		return 0, fmt.Errorf("cannot read %s as an integer", typeName(r.columns[i].Type))
	}
	return parseInt(r.values[i])
}

// integralFloat reads a binary DOUBLE or FLOAT as an integer, if it is one,
// as database/sql would: "SELECT ? + ?" is a DOUBLE in MySQL however
// integral its arguments.
func (r *Rows) integralFloat(i int) (int64, error) {
	f, _ := r.float64(i)
	if f != math.Trunc(f) || f < math.MinInt64 || f >= math.MaxInt64 {
		return 0, fmt.Errorf("cannot read %v as an integer", f)
	}
	return int64(f), nil
}

// uint64 reads an integer that may not be negative.
func (r *Rows) uint64(i int) (uint64, error) {
	if r.columns[i].Type == typeBit {
		return bits(r.values[i]), nil
	}
	if t := r.columns[i].Type; r.binary && (t == typeDouble || t == typeFloat) {
		n, err := r.integralFloat(i)
		if err == nil && n < 0 {
			return 0, errRange
		}
		return uint64(n), err
	}
	if !r.integer(i) {
		if r.binary && !r.stringType(i) && r.columns[i].Type != typeNewDecimal {
			return 0, fmt.Errorf("cannot read %s as an integer", typeName(r.columns[i].Type))
		}
		return parseUint(r.values[i])
	}
	if r.columns[i].Unsigned() {
		v := r.values[i]
		switch len(v) {
		case 1:
			return uint64(v[0]), nil
		case 2:
			return uint64(binary.LittleEndian.Uint16(v)), nil
		case 4:
			return uint64(binary.LittleEndian.Uint32(v)), nil
		}
		return binary.LittleEndian.Uint64(v), nil
	}
	n, err := r.int64(i)
	if err == nil && n < 0 {
		return 0, errRange
	}
	return uint64(n), err
}

func (r *Rows) float64(i int) (float64, error) {
	if r.binary {
		v := r.values[i]
		switch r.columns[i].Type {
		case typeDouble:
			return math.Float64frombits(binary.LittleEndian.Uint64(v)), nil
		case typeFloat:
			return float64(math.Float32frombits(binary.LittleEndian.Uint32(v))), nil
		}
		if r.integer(i) {
			if r.columns[i].Unsigned() {
				u, err := r.uint64(i)
				return float64(u), err
			}
			n, err := r.int64(i)
			return float64(n), err
		}
	}
	return parseFloat(r.values[i], 64)
}

func (r *Rows) temporal(i int) bool { return isDate(r.columns[i].Type) }

func (r *Rows) time(i int) (time.Time, error) {
	if !r.temporal(i) && !r.stringType(i) {
		return time.Time{}, fmt.Errorf("cannot read %s as a time", typeName(r.columns[i].Type))
	}
	if r.binary && r.temporal(i) {
		return decodeDateTime(r.values[i], r.c.location)
	}
	return parseDateTime(r.values[i], r.c.location)
}

func (r *Rows) duration(i int) (time.Duration, error) {
	if r.binary && r.columns[i].Type == typeTime {
		return decodeDuration(r.values[i])
	}
	return parseDuration(r.values[i])
}

// stringType reports whether the column's value is text or bytes in both
// protocols.
func (r *Rows) stringType(i int) bool {
	switch r.columns[i].Type {
	case typeVarchar, typeVarString, typeString, typeTinyBlob, typeMediumBlob,
		typeLongBlob, typeBlob, typeEnum, typeSet, typeJSON, typeBit, typeGeometry,
		typeDecimal, typeNewDecimal, typeVector:
		return true
	}
	return false
}

// text returns the value as the server would write it in text: the bytes
// themselves for text, and the binary protocol's numbers and times formatted.
// The result aliases the read buffer when the value is already text, and buf
// otherwise.
func (r *Rows) text(i int, buf []byte) ([]byte, error) {
	if !r.binary || r.stringType(i) {
		return r.values[i], nil
	}
	col := &r.columns[i]
	switch {
	case r.integer(i) && col.Unsigned():
		u, err := r.uint64(i)
		return strconv.AppendUint(buf, u, 10), err
	case r.integer(i):
		n, err := r.int64(i)
		return strconv.AppendInt(buf, n, 10), err
	case col.Type == typeDouble:
		f, _ := r.float64(i)
		return strconv.AppendFloat(buf, f, 'g', -1, 64), nil
	case col.Type == typeFloat:
		f, _ := r.float64(i)
		return strconv.AppendFloat(buf, f, 'g', -1, 32), nil
	case col.Type == typeTime:
		d, err := r.duration(i)
		return appendDurationText(buf, d, col.Decimals), err
	case r.temporal(i):
		t, err := r.time(i)
		return appendDateTimeText(buf, t, col.Type, col.Decimals), err
	}
	return r.values[i], nil
}

// bits reads a BIT value, which is big-endian.
func bits(v []byte) uint64 {
	var u uint64
	for _, b := range v {
		u = u<<8 | uint64(b)
	}
	return u
}

func typeName(t byte) string {
	switch t {
	case typeDecimal, typeNewDecimal:
		return "DECIMAL"
	case typeTiny:
		return "TINYINT"
	case typeShort:
		return "SMALLINT"
	case typeLong:
		return "INT"
	case typeFloat:
		return "FLOAT"
	case typeDouble:
		return "DOUBLE"
	case typeNull:
		return "NULL"
	case typeTimestamp:
		return "TIMESTAMP"
	case typeLongLong:
		return "BIGINT"
	case typeInt24:
		return "MEDIUMINT"
	case typeDate, typeNewDate:
		return "DATE"
	case typeTime:
		return "TIME"
	case typeDateTime:
		return "DATETIME"
	case typeYear:
		return "YEAR"
	case typeVarchar, typeVarString:
		return "VARCHAR"
	case typeBit:
		return "BIT"
	case typeJSON:
		return "JSON"
	case typeEnum:
		return "ENUM"
	case typeSet:
		return "SET"
	case typeTinyBlob, typeMediumBlob, typeLongBlob, typeBlob:
		return "BLOB"
	case typeString:
		return "CHAR"
	case typeGeometry:
		return "GEOMETRY"
	case typeVector:
		return "VECTOR"
	}
	return "UNKNOWN"
}
