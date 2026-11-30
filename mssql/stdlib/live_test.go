// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/mssql"
)

func open(t *testing.T) *sql.DB {
	t.Helper()
	url := os.Getenv("MSSQL_URL")
	if url == "" {
		t.Skip("MSSQL_URL not set")
	}
	db, err := sql.Open("caduceus-sqlserver", url)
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
	if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS caduceus_std"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "CREATE TABLE caduceus_std (id int IDENTITY PRIMARY KEY, name nvarchar(20), at datetime2(3), n decimal(10,2))"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS caduceus_std") })
	when := time.Date(2026, 1, 2, 3, 4, 5, 6000000, time.UTC)
	res, err := db.ExecContext(ctx, "INSERT INTO caduceus_std (name, at, n) VALUES (@p1, @p2, @p3), (NULL, NULL, NULL)", "ada", when, 1.25)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 2 {
		t.Fatalf("affected %d", n)
	}
	if _, err := res.LastInsertId(); err == nil {
		t.Fatal("LastInsertId reported an id")
	}
	for _, args := range [][]any{nil, {0}, {sql.Named("min", 0)}} {
		query := "SELECT id, name, at, n FROM caduceus_std ORDER BY id"
		switch {
		case len(args) == 0:
		case args[0] == 0:
			query = "SELECT id, name, at, n FROM caduceus_std WHERE id > @p1 ORDER BY id"
		default:
			query = "SELECT id, name, at, n FROM caduceus_std WHERE id > @min ORDER BY id"
		}
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			t.Fatal(err)
		}
		types, _ := rows.ColumnTypes()
		if types[1].DatabaseTypeName() != "NVARCHAR" || types[3].DatabaseTypeName() != "DECIMAL" {
			t.Errorf("types %s %s", types[1].DatabaseTypeName(), types[3].DatabaseTypeName())
		}
		if p, s, ok := types[3].DecimalSize(); !ok || p != 10 || s != 2 {
			t.Errorf("decimal size %d %d %v", p, s, ok)
		}
		if n, ok := types[1].Length(); !ok || n != 20 {
			t.Errorf("length %d %v", n, ok)
		}
		rows.Next()
		var (
			id   int
			name string
			at   time.Time
			n    float64
		)
		if err := rows.Scan(&id, &name, &at, &n); err != nil {
			t.Fatal(err)
		}
		if id != 1 || name != "ada" || !at.Equal(when) || n != 1.25 {
			t.Errorf("got %d %q %v %v", id, name, at, n)
		}
		rows.Next()
		var (
			ns  sql.NullString
			nt  sql.NullTime
			raw sql.RawBytes
			any any
		)
		if err := rows.Scan(&any, &ns, &nt, &raw); err != nil {
			t.Fatal(err)
		}
		if ns.Valid || nt.Valid || raw != nil || any != int64(2) {
			t.Errorf("got %v %v %v %#v", ns, nt, raw, any)
		}
		if rows.Next() {
			t.Error("a third row")
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		_ = rows.Close()
	}
}

func TestLiveDatabaseSQLTx(t *testing.T) {
	db := open(t)
	ctx := t.Context()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSnapshot})
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := tx.QueryRowContext(ctx, "SELECT @p1", 5).Scan(&n); err == nil {
		// Snapshot isolation needs ALLOW_SNAPSHOT_ISOLATION on the
		// database; either answer is the server's.
		_ = n
	}
	_ = tx.Rollback()
	tx, err = db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, "SELECT @p1", 5).Scan(&n); err != nil || n != 5 {
		t.Fatal(err, n)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelLinearizable}); err == nil {
		t.Fatal("an unsupported isolation level was accepted")
	}
	if _, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true}); err == nil {
		t.Fatal("a read-only transaction was accepted")
	}
}

func TestLiveDatabaseSQLPrepare(t *testing.T) {
	db := open(t)
	ctx := t.Context()
	stmt, err := db.PrepareContext(ctx, "SELECT @p1 + @p2")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	var n int
	if err := stmt.QueryRowContext(ctx, 2, 3).Scan(&n); err != nil || n != 5 {
		t.Fatal(err, n)
	}
	if err := stmt.QueryRowContext(ctx, 2).Scan(&n); err == nil {
		t.Fatal("too few arguments accepted")
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Raw(func(dc any) error {
		if dc.(*Conn).Raw().ServerVersion() == 0 {
			return errors.New("no server version")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var serverErr *mssql.Error
	if _, err := db.ExecContext(ctx, "SELECT * FROM caduceus_none"); !errors.As(err, &serverErr) {
		t.Fatalf("got %v", err)
	}
}

// The session a connection goes back to the pool with is reset before the
// next caller's first request.
func TestLiveDatabaseSQLReset(t *testing.T) {
	db := open(t)
	db.SetMaxOpenConns(1)
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, "CREATE TABLE #caduceus_left (n int)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "SELECT * FROM #caduceus_left"); err == nil {
		t.Fatal("a temporary table outlived its caller")
	}
}
