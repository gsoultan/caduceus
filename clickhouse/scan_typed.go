// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"database/sql"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/netip"
	"strconv"
	"time"
)

// The scan helpers write a decoded value into the destinations they know,
// reporting false for any other, which the caller then converts by
// reflection.

func scanInt64(v int64, dest any) (bool, error) {
	switch d := dest.(type) {
	case *int64:
		*d = v
	case *int:
		*d = int(v)
	case *int32:
		if v < math.MinInt32 || v > math.MaxInt32 {
			return true, rangeError(v, "int32")
		}
		*d = int32(v)
	case *int16:
		if v < math.MinInt16 || v > math.MaxInt16 {
			return true, rangeError(v, "int16")
		}
		*d = int16(v)
	case *int8:
		if v < math.MinInt8 || v > math.MaxInt8 {
			return true, rangeError(v, "int8")
		}
		*d = int8(v)
	case *uint64, *uint, *uint32, *uint16, *uint8:
		if v < 0 {
			return true, rangeError(v, "an unsigned integer")
		}
		return scanUint64(uint64(v), dest)
	case *float64:
		*d = float64(v)
	case *float32:
		*d = float32(v)
	case *string:
		*d = strconv.FormatInt(v, 10)
	case *bool:
		*d = v != 0
	case *sql.NullInt64:
		*d = sql.NullInt64{Int64: v, Valid: true}
	case *sql.NullInt32:
		if v < math.MinInt32 || v > math.MaxInt32 {
			return true, rangeError(v, "int32")
		}
		*d = sql.NullInt32{Int32: int32(v), Valid: true}
	case *sql.NullInt16:
		if v < math.MinInt16 || v > math.MaxInt16 {
			return true, rangeError(v, "int16")
		}
		*d = sql.NullInt16{Int16: int16(v), Valid: true}
	case *sql.NullFloat64:
		*d = sql.NullFloat64{Float64: float64(v), Valid: true}
	case *sql.NullString:
		*d = sql.NullString{String: strconv.FormatInt(v, 10), Valid: true}
	case *sql.NullBool:
		*d = sql.NullBool{Bool: v != 0, Valid: true}
	default:
		return false, nil
	}
	return true, nil
}

func scanUint64(v uint64, dest any) (bool, error) {
	switch d := dest.(type) {
	case *uint64:
		*d = v
	case *uint:
		*d = uint(v)
	case *uint32:
		if v > math.MaxUint32 {
			return true, rangeError(v, "uint32")
		}
		*d = uint32(v)
	case *uint16:
		if v > math.MaxUint16 {
			return true, rangeError(v, "uint16")
		}
		*d = uint16(v)
	case *uint8:
		if v > math.MaxUint8 {
			return true, rangeError(v, "uint8")
		}
		*d = uint8(v)
	case *string:
		*d = strconv.FormatUint(v, 10)
	case *float64:
		*d = float64(v)
	case *float32:
		*d = float32(v)
	case *sql.NullString:
		*d = sql.NullString{String: strconv.FormatUint(v, 10), Valid: true}
	default:
		if v > math.MaxInt64 {
			return false, nil
		}
		return scanInt64(int64(v), dest)
	}
	return true, nil
}

func rangeError(v any, typ string) error { return fmt.Errorf("%v is out of the range of %s", v, typ) }

func scanFloat64(v float64, dest any) (bool, error) {
	switch d := dest.(type) {
	case *float64:
		*d = v
	case *float32:
		*d = float32(v)
	case *string:
		*d = strconv.FormatFloat(v, 'g', -1, 64)
	case *sql.NullFloat64:
		*d = sql.NullFloat64{Float64: v, Valid: true}
	case *sql.NullString:
		*d = sql.NullString{String: strconv.FormatFloat(v, 'g', -1, 64), Valid: true}
	default:
		return false, nil
	}
	return true, nil
}

func scanBool(v bool, dest any) (bool, error) {
	switch d := dest.(type) {
	case *bool:
		*d = v
		return true, nil
	case *sql.NullBool:
		*d = sql.NullBool{Bool: v, Valid: true}
		return true, nil
	}
	n := int64(0)
	if v {
		n = 1
	}
	return scanInt64(n, dest)
}

func scanTime(v time.Time, dest any) (bool, error) {
	switch d := dest.(type) {
	case *time.Time:
		*d = v
	case *sql.NullTime:
		*d = sql.NullTime{Time: v, Valid: true}
	case *string:
		*d = v.Format(time.RFC3339Nano)
	case *int64:
		*d = v.Unix()
	default:
		return false, nil
	}
	return true, nil
}

// scanBytes writes text into a string or byte destination. A []byte is a
// copy; a sql.RawBytes aliases the block, until the next call to Next.
func scanBytes(v []byte, dest any) (bool, error) {
	switch d := dest.(type) {
	case *string:
		*d = string(v)
	case *[]byte:
		*d = append(make([]byte, 0, len(v)), v...)
	case *sql.RawBytes:
		*d = v
	case *sql.NullString:
		*d = sql.NullString{String: string(v), Valid: true}
	default:
		return false, nil
	}
	return true, nil
}

// uuidBytes is a UUID in its usual byte order; the wire has each half
// little-endian.
func uuidBytes(p []byte) [16]byte {
	var u [16]byte
	for i := range 8 {
		u[i], u[8+i] = p[7-i], p[15-i]
	}
	return u
}

func formatUUID(u [16]byte) string {
	var b [36]byte
	hex.Encode(b[0:8], u[0:4])
	b[8] = '-'
	hex.Encode(b[9:13], u[4:6])
	b[13] = '-'
	hex.Encode(b[14:18], u[6:8])
	b[18] = '-'
	hex.Encode(b[19:23], u[8:10])
	b[23] = '-'
	hex.Encode(b[24:], u[10:])
	return string(b[:])
}

func scanUUID(p []byte, dest any) (bool, error) {
	u := uuidBytes(p)
	switch d := dest.(type) {
	case *[16]byte:
		*d = u
	case *[]byte:
		*d = u[:]
	case *string:
		*d = formatUUID(u)
	case *sql.NullString:
		*d = sql.NullString{String: formatUUID(u), Valid: true}
	default:
		return false, nil
	}
	return true, nil
}

func scanAddr(v netip.Addr, dest any) (bool, error) {
	switch d := dest.(type) {
	case *netip.Addr:
		*d = v
	case *net.IP:
		*d = net.IP(v.AsSlice())
	case *string:
		*d = v.String()
	default:
		return false, nil
	}
	return true, nil
}

func scanBig(v *big.Int, dest any) (bool, error) {
	switch d := dest.(type) {
	case *big.Int:
		d.Set(v)
	case **big.Int:
		*d = v
	case *string:
		*d = v.String()
	default:
		if v.IsInt64() {
			return scanInt64(v.Int64(), dest)
		}
		if v.IsUint64() {
			return scanUint64(v.Uint64(), dest)
		}
		return false, nil
	}
	return true, nil
}
