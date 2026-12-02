// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"database/sql"
	"database/sql/driver"
	"testing"
)

// A database/sql Valuer returns a driver.Value, which is a type of its own and
// not any, so its Value method does not satisfy codec.Valuer. Every
// sql.NullString, sql.NullInt64 and sql.NullTime used to fall through to the
// reflection path and reach the server as JSON: a NULL string column stored
// the text {"String":"","Valid":false}.
func TestEncodeCallsADatabaseSQLValuer(t *testing.T) {
	for _, tc := range []struct {
		name     string
		arg      any
		oid      uint32
		want     string
		wantNull bool
	}{
		{"a valid NullString", sql.NullString{String: "wf-1", Valid: true}, Text, "wf-1", false},
		{"an invalid NullString is NULL", sql.NullString{}, Text, "", true},
		{"an invalid NullInt64 is NULL", sql.NullInt64{}, Int8, "", true},
		{"a valid NullInt64", sql.NullInt64{Int64: 7, Valid: true}, Text, "7", false},
		{"a nil pointer to one is NULL", (*sql.NullString)(nil), Text, "", true},
		{"a custom Valuer", celsius(21.5), Text, "21.5C", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, _, null, err := Encode(nil, tc.oid, tc.arg)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if null != tc.wantNull || (!null && string(got) != tc.want) {
				t.Errorf("Encode(%#v) = %q null=%v, want %q null=%v", tc.arg, got, null, tc.want, tc.wantNull)
			}
		})
	}
}

// A Valuer that hands back another Valuer is refused, as codec.Valuer is,
// rather than recursing.
func TestEncodeRefusesADatabaseSQLValuerReturningAValuer(t *testing.T) {
	if _, _, _, err := Encode(nil, Text, loop{}); err == nil {
		t.Error("Encode accepted a Valuer that returned another Valuer")
	}
}

type celsius float64

func (c celsius) Value() (driver.Value, error) { return "21.5C", nil }

type loop struct{}

func (loop) Value() (driver.Value, error) { return loop{}, nil }
