// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package benchmarks

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/mssql"
	_ "github.com/gsoultan/caduceus/mssql/stdlib"
	_ "github.com/microsoft/go-mssqldb"
)

// caduceus/mssql against microsoft/go-mssqldb, the SQL Server driver Go
// programs use, on one connection with one caller.
//
// go-mssqldb runs twice: as most programs use it, db.Query with arguments,
// which it sends as sp_executesql every time, and through a statement
// prepared once with db.Prepare, which it runs as sp_execute on a handle,
// its fastest mode. caduceus prepares once per connection on its own and
// keeps the handle, with or without db.Prepare.
//
// MSSQL_DSN is a go-mssqldb URL, such as
// sqlserver://sa:secret@127.0.0.1:1433?encrypt=false&TrustServerCertificate=true,
// which caduceus reads too. encrypt=false encrypts the login alone in both
// drivers.

type mssqlSide struct {
	native *mssql.Conn
	// db and stmts are what the database/sql closures use, switched
	// between drivers by run; stmts is nil where statements are not
	// prepared.
	db      *sql.DB
	stmts   map[string]*sql.Stmt
	drivers []mssqlDB
}

type mssqlDB struct {
	name     string
	db       *sql.DB
	prepared bool
}

func mssqlConnections(b *testing.B) *mssqlSide {
	b.Helper()
	dsn := os.Getenv("MSSQL_DSN")
	if dsn == "" {
		b.Skip("MSSQL_DSN not set")
	}
	ctx := b.Context()
	native, err := mssql.Connect(ctx, dsn)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = native.Close(context.Background()) })
	side := &mssqlSide{native: native}
	for _, d := range []struct {
		name, driver string
		prepared     bool
	}{
		{"database-sql-caduceus", "caduceus-sqlserver", false},
		{"go-mssqldb", "sqlserver", false},
		{"go-mssqldb-prepared", "sqlserver", true},
	} {
		db, err := sql.Open(d.driver, dsn)
		if err != nil {
			b.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		db.SetConnMaxLifetime(0)
		if err := db.PingContext(ctx); err != nil {
			b.Fatal(err)
		}
		side.drivers = append(side.drivers, mssqlDB{d.name, db, d.prepared})
		b.Cleanup(func() { _ = db.Close() })
	}
	return side
}

// stmt is q prepared on the current database/sql handle, or nil if the
// contender does not prepare.
func (s *mssqlSide) stmt(b *testing.B, q string) *sql.Stmt {
	if s.stmts == nil {
		return nil
	}
	if st := s.stmts[q]; st != nil {
		return st
	}
	st, err := s.db.PrepareContext(b.Context(), q)
	if err != nil {
		b.Fatal(err)
	}
	s.stmts[q] = st
	b.Cleanup(func() { _ = st.Close() })
	return st
}

func (s *mssqlSide) queryRow(b *testing.B, ctx context.Context, q string, args ...any) *sql.Row {
	if st := s.stmt(b, q); st != nil {
		return st.QueryRowContext(ctx, args...)
	}
	return s.db.QueryRowContext(ctx, q, args...)
}

func (s *mssqlSide) query(b *testing.B, ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	if st := s.stmt(b, q); st != nil {
		return st.QueryContext(ctx, args...)
	}
	return s.db.QueryContext(ctx, q, args...)
}

func (s *mssqlSide) exec(b *testing.B, ctx context.Context, q string, args ...any) (sql.Result, error) {
	if st := s.stmt(b, q); st != nil {
		return st.ExecContext(ctx, args...)
	}
	return s.db.ExecContext(ctx, q, args...)
}

func (s *mssqlSide) run(b *testing.B, native, std func(b *testing.B, ctx context.Context)) {
	type contender struct {
		name string
		run  func(b *testing.B, ctx context.Context)
	}
	contenders := []contender{{"caduceus", native}}
	for _, d := range s.drivers {
		contenders = append(contenders, contender{d.name, func(b *testing.B, ctx context.Context) {
			s.db, s.stmts = d.db, nil
			if d.prepared {
				s.stmts = map[string]*sql.Stmt{}
			}
			std(b, ctx)
		}})
	}
	for _, c := range contenders {
		b.Run(c.name, func(b *testing.B) {
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			start := processCPU()
			c.run(b, ctx)
			b.ReportMetric(float64(processCPU()-start)/float64(b.N), "cpu-ns/op")
		})
	}
}

// mssqlFixture creates a table of n rows: an id, a name, a time and an
// amount, the columns a typical read decodes.
func mssqlFixture(b *testing.B, c *mssql.Conn, n int) {
	b.Helper()
	ctx := b.Context()
	for _, q := range []string{
		"DROP TABLE IF EXISTS bench_customers",
		"CREATE TABLE bench_customers (id int PRIMARY KEY, name nvarchar(64) NOT NULL, created datetime2(6) NOT NULL, amount float NOT NULL)",
	} {
		if _, err := c.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	for from := 1; from <= n; from += 1000 {
		var values strings.Builder
		for i := from; i < from+1000 && i <= n; i++ {
			if values.Len() > 0 {
				values.WriteByte(',')
			}
			fmt.Fprintf(&values, "(%d,N'customer-%d','2026-01-02 03:04:05.%06d',%d.5)", i, i, i, i)
		}
		if _, err := c.Exec(ctx, "INSERT INTO bench_customers VALUES "+values.String()); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMSSQLQueryRow(b *testing.B) {
	s := mssqlConnections(b)
	mssqlFixture(b, s.native, 1000)
	const q = "SELECT id, name, created, amount FROM bench_customers WHERE id = @p1"
	var (
		id     int64
		name   string
		at     time.Time
		amount float64
	)
	s.run(b, func(b *testing.B, ctx context.Context) {
		for i := 0; b.Loop(); i++ {
			if err := s.native.QueryRow(ctx, q, i%1000+1).Scan(&id, &name, &at, &amount); err != nil {
				b.Fatal(err)
			}
		}
	}, func(b *testing.B, ctx context.Context) {
		for i := 0; b.Loop(); i++ {
			if err := s.queryRow(b, ctx, q, i%1000+1).Scan(&id, &name, &at, &amount); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func benchmarkMSSQLRows(b *testing.B, n int, withArg bool) {
	s := mssqlConnections(b)
	mssqlFixture(b, s.native, n)
	q := "SELECT id, name, created, amount FROM bench_customers"
	var args []any
	if withArg {
		q += " WHERE id > @p1"
		args = []any{0}
	}
	var (
		id     int64
		name   string
		at     time.Time
		amount float64
	)
	dest := []any{&id, &name, &at, &amount}
	s.run(b, func(b *testing.B, ctx context.Context) {
		for b.Loop() {
			rows, err := s.native.Query(ctx, q, args...)
			if err != nil {
				b.Fatal(err)
			}
			count := 0
			for rows.Next() {
				if err := rows.Scan(dest...); err != nil {
					b.Fatal(err)
				}
				count++
			}
			if err := rows.Close(); err != nil || count != n {
				b.Fatal(err, count)
			}
		}
	}, func(b *testing.B, ctx context.Context) {
		for b.Loop() {
			rows, err := s.query(b, ctx, q, args...)
			if err != nil {
				b.Fatal(err)
			}
			count := 0
			for rows.Next() {
				if err := rows.Scan(dest...); err != nil {
					b.Fatal(err)
				}
				count++
			}
			if err := rows.Close(); err != nil || count != n {
				b.Fatal(err, count)
			}
		}
	})
}

func BenchmarkMSSQLRows1000Batch(b *testing.B) { benchmarkMSSQLRows(b, 1000, false) }
func BenchmarkMSSQLRows1000RPC(b *testing.B)   { benchmarkMSSQLRows(b, 1000, true) }
func BenchmarkMSSQLRows10(b *testing.B)        { benchmarkMSSQLRows(b, 10, true) }

func BenchmarkMSSQLExec(b *testing.B) {
	s := mssqlConnections(b)
	mssqlFixture(b, s.native, 1000)
	const q = "UPDATE bench_customers SET amount = @p1 WHERE id = @p2"
	s.run(b, func(b *testing.B, ctx context.Context) {
		for i := 0; b.Loop(); i++ {
			if _, err := s.native.Exec(ctx, q, float64(i), i%1000+1); err != nil {
				b.Fatal(err)
			}
		}
	}, func(b *testing.B, ctx context.Context) {
		for i := 0; b.Loop(); i++ {
			if _, err := s.exec(b, ctx, q, float64(i), i%1000+1); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkMSSQLTransaction is a read and a write in a transaction.
func BenchmarkMSSQLTransaction(b *testing.B) {
	s := mssqlConnections(b)
	mssqlFixture(b, s.native, 1000)
	const (
		read  = "SELECT amount FROM bench_customers WHERE id = @p1"
		write = "UPDATE bench_customers SET amount = @p1 WHERE id = @p2"
	)
	var amount float64
	s.run(b, func(b *testing.B, ctx context.Context) {
		for i := 0; b.Loop(); i++ {
			tx, err := s.native.Begin(ctx)
			if err != nil {
				b.Fatal(err)
			}
			id := i%1000 + 1
			if err := tx.QueryRow(ctx, read, id).Scan(&amount); err != nil {
				b.Fatal(err)
			}
			if _, err := tx.Exec(ctx, write, amount+1, id); err != nil {
				b.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				b.Fatal(err)
			}
		}
	}, func(b *testing.B, ctx context.Context) {
		// Prepared before the loop: preparing on the pool inside the
		// transaction would wait for the one connection the transaction
		// holds.
		s.stmt(b, read)
		s.stmt(b, write)
		for i := 0; b.Loop(); i++ {
			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			id := i%1000 + 1
			var row *sql.Row
			if s.stmts != nil {
				row = tx.StmtContext(ctx, s.stmt(b, read)).QueryRowContext(ctx, id)
			} else {
				row = tx.QueryRowContext(ctx, read, id)
			}
			if err := row.Scan(&amount); err != nil {
				b.Fatal(err)
			}
			if s.stmts != nil {
				_, err = tx.StmtContext(ctx, s.stmt(b, write)).ExecContext(ctx, amount+1, id)
			} else {
				_, err = tx.ExecContext(ctx, write, amount+1, id)
			}
			if err != nil {
				b.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
