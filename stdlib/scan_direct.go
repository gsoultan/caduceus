// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"database/sql"
	"time"

	"github.com/gsoultan/caduceus/codec"
	"github.com/gsoultan/caduceus/wire"
)

// scanDirect decodes a column that is not NULL straight into dest, and
// reports whether it did. It knows only the pairs of column and destination
// for which decoding gives exactly what database/sql's conversion of the
// column's driver.Value would give, which TestLiveScanColumnMatchesConvertAssign
// holds it to; for any other pair it does nothing and returns false.
func scanDirect(field *wire.Field, raw []byte, dest any) (bool, error) {
	oid, format := field.DataTypeOID, field.Format
	scan := func(into any) (bool, error) { return true, codec.Scan(oid, format, raw, into) }
	switch scanType(oid) {
	case int64Type:
		switch d := dest.(type) {
		case *int64, *int, *int32:
			return scan(d)
		case *sql.NullInt64:
			d.Valid = true
			return scan(&d.Int64)
		}
	case float64Type:
		switch d := dest.(type) {
		case *float64:
			return scan(d)
		case *sql.NullFloat64:
			d.Valid = true
			return scan(&d.Float64)
		}
	case boolType:
		switch d := dest.(type) {
		case *bool:
			return scan(d)
		case *sql.NullBool:
			d.Valid = true
			return scan(&d.Bool)
		}
	case bytesType:
		// codec copies the bytes, as database/sql copies them out of a
		// driver.Value; sql.RawBytes, which would not be copied, is not here.
		if d, ok := dest.(*[]byte); ok {
			return scan(d)
		}
	case timeType:
		switch d := dest.(type) {
		case *time.Time:
			return scan(d)
		case *sql.NullTime:
			d.Valid = true
			return scan(&d.Time)
		}
	case stringType:
		switch d := dest.(type) {
		case *string:
			return scan(d)
		case *float64, *int64:
			// A numeric, as amounts usually are, without its text in between.
			if oid == codec.Numeric {
				return scan(d)
			}
		case *sql.NullString:
			d.Valid = true
			return scan(&d.String)
		}
	}
	return false, nil
}
