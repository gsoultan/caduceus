// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"database/sql"
	"math/big"
	"testing"
)

// A Map keyed by an Array or a Tuple has string keys in Go, which cannot key
// a map by a slice; the natural value used to be built with the slice as its
// key all the same, and panicked, which through database/sql deadlocked the
// connection in Rows.Close.
func TestLiveMapWithAnUncomparableKey(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	for _, query := range []string{
		"SELECT map([1, 2], 'a', [3], 'b')",
		"SELECT map((1, 'x'), 10, (2, 'y'), 20)",
	} {
		rows, err := c.Query(ctx, query)
		if err != nil {
			t.Fatal(err)
		}
		if !rows.Next() {
			t.Fatalf("%s: no row: %v", query, rows.Err())
		}
		var got any
		if err := rows.Scan(&got); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		if v := rows.Value(0); v == nil {
			t.Errorf("%s: Value = nil", query)
		}
		if rows.Value(1) != nil || rows.Value(-1) != nil {
			t.Errorf("%s: a column that is not there has a value", query)
		}
		rows.Close()
		if got == nil {
			t.Errorf("%s: scanned nil", query)
		}
	}
}

// A nil pointer used to panic Append halfway through a row: a nil
// *sql.NullString in its Value method, which has a value receiver, and a nil
// *big.Int in the integer encoder. The first is NULL, as database/sql takes
// it; the second is refused, and the row with it.
func TestLiveAppendNilPointers(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	exec(t, c, "CREATE OR REPLACE TABLE caduceus_nils (s Nullable(String), n Int128, d Decimal(20, 2)) ENGINE = Memory")
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP TABLE IF EXISTS caduceus_nils") })
	b, err := c.PrepareBatch(ctx, "INSERT INTO caduceus_nils")
	if err != nil {
		t.Fatal(err)
	}
	var nullString *sql.NullString
	var nilInt *big.Int
	if err := b.Append(nullString, big.NewInt(1), "1.50"); err != nil {
		t.Fatalf("a nil *sql.NullString: %v", err)
	}
	if err := b.Append("x", nilInt, "1"); err == nil {
		t.Error("a nil *big.Int was taken for an Int128")
	}
	if err := b.Append("x", 2, nilInt); err == nil {
		t.Error("a nil *big.Int was taken for a Decimal")
	}
	if r, err := b.Send(); err != nil || r.RowsAffected() != 1 {
		t.Fatalf("Send = %d, %v", r.RowsAffected(), err)
	}
	var isNull uint8
	if err := c.QueryRow(ctx, "SELECT s IS NULL FROM caduceus_nils").Scan(&isNull); err != nil || isNull != 1 {
		t.Fatalf("the row: %d, %v", isNull, err)
	}
}

// A number appended to an Enum column was cut to the enum's width whatever
// it was: 300 went into an Enum8 as 44, a value the enum names otherwise or
// not at all. A number the enum does not have is now refused.
func TestLiveEnumRefusesAValueItDoesNotHave(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	exec(t, c, "CREATE OR REPLACE TABLE caduceus_enum (e Enum8('a' = 1, 'b' = 44)) ENGINE = Memory")
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP TABLE IF EXISTS caduceus_enum") })
	b, err := c.PrepareBatch(ctx, "INSERT INTO caduceus_enum")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Append(300); err == nil {
		t.Error("300 was taken for an Enum8")
	}
	if err := b.Append(1); err != nil {
		t.Fatal(err)
	}
	if err := b.Append("b"); err != nil {
		t.Fatal(err)
	}
	if r, err := b.Send(); err != nil || r.RowsAffected() != 2 {
		t.Fatalf("Send = %d, %v", r.RowsAffected(), err)
	}
}

// A named argument of a type with no text form was bound as the empty
// string, and the query ran with that; a positional one was refused.
func TestLiveNamedArgumentOfNoTypeIsRefused(t *testing.T) {
	c := connect(t)
	var got string
	err := c.QueryRow(t.Context(), "SELECT {s:String}", Named("s", struct{ X int }{1})).Scan(&got)
	if err == nil {
		t.Fatalf("bound as %q", got)
	}
}
