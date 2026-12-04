// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"
)

func TestLiveDatabaseSQL(t *testing.T) {
	url := os.Getenv("ORACLE_URL")
	if url == "" {
		t.Skip("ORACLE_URL is not set")
	}
	db, err := sql.Open("caduceus-oracle", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	db.ExecContext(ctx, "DROP TABLE caduceus_stdlib PURGE")
	if _, err := db.ExecContext(ctx, "CREATE TABLE caduceus_stdlib (id NUMBER(10) PRIMARY KEY, name VARCHAR2(20), amount NUMBER(10,2), at TIMESTAMP)"); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(context.Background(), "DROP TABLE caduceus_stdlib PURGE")
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for i := 1; i <= 50; i++ {
		if _, err := tx.ExecContext(ctx, "INSERT INTO caduceus_stdlib VALUES (:1, :2, :3, :4)", i, "n", 1.25*float64(i), at); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var (
		n      int
		sum    float64
		amount string
	)
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*), SUM(amount) FROM caduceus_stdlib").Scan(&n, &sum); err != nil {
		t.Fatal(err)
	}
	if n != 50 || sum != 1593.75 {
		t.Fatalf("%d %v", n, sum)
	}
	if err := db.QueryRowContext(ctx, "SELECT amount FROM caduceus_stdlib WHERE id = :id", sql.Named("id", 3)).Scan(&amount); err != nil || amount != "3.75" {
		t.Fatalf("%q %v", amount, err)
	}
	rows, err := db.QueryContext(ctx, "SELECT id, name, at FROM caduceus_stdlib ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	types, _ := rows.ColumnTypes()
	if types[0].DatabaseTypeName() != "NUMBER" || types[2].DatabaseTypeName() != "TIMESTAMP" {
		t.Errorf("%s %s", types[0].DatabaseTypeName(), types[2].DatabaseTypeName())
	}
	count := 0
	for rows.Next() {
		var id int64
		var name sql.NullString
		var got time.Time
		if err := rows.Scan(&id, &name, &got); err != nil {
			t.Fatal(err)
		}
		count++
		if !got.Equal(at) || name.String != "n" {
			t.Fatalf("%d %v %v", id, name, got)
		}
	}
	if err := rows.Err(); err != nil || count != 50 {
		t.Fatalf("%d %v", count, err)
	}
	var out string
	if _, err := db.ExecContext(ctx, "BEGIN :1 := 'x' || :2; END;", sql.Out{Dest: &out}, "y"); err != nil || out != "xy" {
		t.Fatalf("%q %v", out, err)
	}
	// The pool hands out many connections at once.
	db.SetMaxOpenConns(8)
	errs := make(chan error, 16)
	for range 16 {
		go func() {
			var v int
			errs <- db.QueryRowContext(ctx, "SELECT COUNT(*) FROM caduceus_stdlib").Scan(&v)
		}()
	}
	for range 16 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}
