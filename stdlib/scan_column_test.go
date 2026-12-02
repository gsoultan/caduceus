// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus"
)

// ScanColumn decodes straight into the caller's destination where it can, so
// that a value need not be boxed into a driver.Value first. That is only
// sound if the caller cannot tell: every destination must end up holding
// exactly what database/sql's own conversion of the driver.Value would have
// put there, and fail where that would have failed. This checks both, column
// type by destination type, against a real server.
func TestLiveScanColumnMatchesConvertAssign(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	conn, err := caduceus.Connect(t.Context(), dsn, caduceus.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(t.Context())

	exprs := []string{
		"7::int2", "-7::int4", "(1::int8 << 40)", "(1::int8 << 62)", "4294967295::oid",
		"1.5::float4", "2.25::float8", "'NaN'::float8", "'Infinity'::float8",
		"true", "false", "'\\x0102'::bytea", "''::bytea",
		"'2026-01-02'::date", "'2026-01-02 03:04:05.123456'::timestamp", "'2026-01-02 03:04:05+05'::timestamptz",
		"'infinity'::timestamptz", "'-infinity'::date",
		"'customer-42'::text", "''::text", "'x'::varchar(20)", "'ab'::char(4)", "'42'::text", "'1.5'::text", "'t'::text",
		"12.50::numeric(10,2)", "1e400::numeric", "'NaN'::numeric",
		"'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid", "'1 day'::interval", "'{\"a\": 1}'::jsonb", "'[1]'::json",
		"ARRAY[1, 2]", "'12:34:56'::time", "'10.0.0.1/8'::inet",
		"'$1.50'::money", "'12:00+02'::timetz", "B'101'", "'<a/>'::xml", "'a'::\"char\"", "'n'::name",
		"'[1,5)'::int4range", "'08:00:2b:01:02:03'::macaddr", "'(1,2)'::point", "'0/16B3748'::pg_lsn",
		"'{a,b}'::text[]", "'-0'::float8", "'-0'::numeric", "1e-20::numeric", "1.0000000000000002::numeric",
		"9223372036854775807::numeric", "9223372036854775808::numeric", "-12.75::numeric",
		"NULL::int4", "NULL::text", "NULL::timestamptz", "NULL::bool", "NULL::bytea", "NULL::float8",
	}
	dests := []func() any{
		func() any { return new(int64) }, func() any { return new(int) }, func() any { return new(int32) },
		func() any { return new(float64) }, func() any { return new(bool) }, func() any { return new([]byte) },
		func() any { return new(time.Time) }, func() any { return new(string) },
		func() any { return new(sql.NullInt64) }, func() any { return new(sql.NullFloat64) },
		func() any { return new(sql.NullBool) }, func() any { return new(sql.NullTime) },
		func() any { return new(sql.NullString) }, func() any { return new(any) }, func() any { return new(sql.RawBytes) },
	}
	for _, expr := range exprs {
		rs, err := conn.Query(t.Context(), "SELECT "+expr)
		if err != nil {
			t.Fatalf("%s: %v", expr, err)
		}
		r := &rows{rows: rs}
		if err := r.NextRow(); err != nil {
			t.Fatalf("%s: NextRow() = %v", expr, err)
		}
		field := r.field(0)
		for _, newDest := range dests {
			want, got := newDest(), newDest()
			value, wantErr := new(scratch).columnValue(field, r.raw[0])
			if wantErr == nil {
				wantErr = sql.ConvertAssign(driver.ScanContext{}, want, value)
			}
			gotErr := r.ScanColumn(driver.ScanContext{}, 0, got)
			name := expr + " into " + reflect.TypeOf(want).String()
			if (gotErr == nil) != (wantErr == nil) {
				t.Errorf("%s: ScanColumn() error = %v, database/sql's = %v", name, gotErr, wantErr)
				continue
			}
			if gotErr == nil && !same(got, want) {
				t.Errorf("%s: ScanColumn() = %#v, database/sql's = %#v", name, reflect.ValueOf(got).Elem().Interface(), reflect.ValueOf(want).Elem().Interface())
			}
		}
		rs.Close()
	}
}

// same is reflect.DeepEqual, for which a NaN equals a NaN, as it does here:
// what the two destinations hold is the same value.
func same(got, want any) bool {
	return reflect.DeepEqual(got, want) || fmt.Sprintf("%#v", reflect.ValueOf(got).Elem().Interface()) == fmt.Sprintf("%#v", reflect.ValueOf(want).Elem().Interface()) && strings.Contains(fmt.Sprint(reflect.ValueOf(want).Elem().Interface()), "NaN")
}
