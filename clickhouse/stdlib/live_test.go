// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"
)

// The live tests run against the server CLICKHOUSE_URL names and are skipped
// without it.

func open(t *testing.T) *sql.DB {
	t.Helper()
	url := os.Getenv("CLICKHOUSE_URL")
	if url == "" {
		t.Skip("CLICKHOUSE_URL not set")
	}
	db, err := sql.Open("caduceus-clickhouse", url)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(2)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestLiveDatabaseSQL(t *testing.T) {
	db := open(t)
	ctx := t.Context()
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	var (
		n      int64
		s      string
		f      sql.NullFloat64
		at     time.Time
		anyVal any
		raw    sql.RawBytes
	)
	row := db.QueryRowContext(ctx, "SELECT toInt64(?), ?, CAST(NULL AS Nullable(Float64)), toDateTime64('2026-01-02 03:04:05.5', 1, 'UTC'), toUInt16(7)", 42, "x'y")
	if err := row.Scan(&n, &s, &f, &at, &anyVal); err != nil {
		t.Fatal(err)
	}
	if n != 42 || s != "x'y" || f.Valid || at.Nanosecond() != 5e8 || anyVal != uint16(7) {
		t.Errorf("%d %q %v %v %#v", n, s, f, at, anyVal)
	}
	rows, err := db.QueryContext(ctx, "SELECT number, toString(number) FROM numbers(3)")
	if err != nil {
		t.Fatal(err)
	}
	types, _ := rows.ColumnTypes()
	if types[0].DatabaseTypeName() != "UInt64" || types[1].ScanType().Kind().String() != "string" {
		t.Errorf("%s %s", types[0].DatabaseTypeName(), types[1].ScanType())
	}
	count := 0
	for rows.Next() {
		if err := rows.Scan(&n, &raw); err != nil {
			t.Fatal(err)
		}
		count++
	}
	if err := rows.Close(); err != nil || count != 3 {
		t.Fatal(count, err)
	}
	if err := db.QueryRowContext(ctx, "SELECT {v:String}", sql.Named("v", "named")).Scan(&s); err != nil || s != "named" {
		t.Errorf("%q, %v", s, err)
	}
	if _, err := db.ExecContext(ctx, "SELECT * FROM caduceus_no_such_table"); err == nil {
		t.Error("no error")
	}
}

// TestLiveDatabaseSQLBatch loads rows the database/sql way clickhouse-go
// established: an INSERT prepared in a transaction, a row per Exec, sent by
// Commit, abandoned by Rollback.
func TestLiveDatabaseSQLBatch(t *testing.T) {
	db := open(t)
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, "CREATE OR REPLACE TABLE caduceus_std_batch (a UInt64, b String) ENGINE = Memory"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS caduceus_std_batch") })
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.PrepareContext(ctx, "INSERT INTO caduceus_std_batch VALUES (?, ?)")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		if _, err := stmt.ExecContext(ctx, i, "row"); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	rolled, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	stmt, err = rolled.PrepareContext(ctx, "INSERT INTO caduceus_std_batch")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stmt.ExecContext(ctx, 1, "gone"); err != nil {
		t.Fatal(err)
	}
	if err := rolled.Rollback(); err != nil {
		t.Fatal(err)
	}
	var n uint64
	if err := db.QueryRowContext(ctx, "SELECT count() FROM caduceus_std_batch").Scan(&n); err != nil || n != 100 {
		t.Errorf("%d, %v", n, err)
	}
	if _, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable}); !errors.Is(err, errTxOptions) {
		t.Errorf("%v", err)
	}
}
