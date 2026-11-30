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

	_ "github.com/go-sql-driver/mysql"
	"github.com/gsoultan/caduceus/mysql"
	_ "github.com/gsoultan/caduceus/mysql/stdlib"
)

// caduceus/mysql against go-sql-driver/mysql, the driver most Go programs use
// for MySQL and MariaDB, on one connection with one caller.
//
// go-sql-driver runs twice: as configured by default, where a statement with
// arguments is prepared, executed and closed every time, and with
// interpolateParams=true, where it formats the arguments into the SQL itself
// and sends one text query, which is its fastest mode. caduceus never
// interpolates: it prepares once per connection and keeps the statement.
//
// MYSQL_DSN is a go-sql-driver DSN, such as
// root:root@tcp(127.0.0.1:3306)/app?tls=false, which caduceus reads too.

type mysqlContender struct {
	name string
	run  func(b *testing.B, ctx context.Context)
}

type mysqlSide struct {
	native *mysql.Conn
	// db is the database/sql handle the "database/sql" closures use,
	// switched between drivers by runMySQL.
	db      *sql.DB
	drivers []namedDB
}

type namedDB struct {
	name string
	db   *sql.DB
}

func mysqlConnections(b *testing.B) *mysqlSide {
	b.Helper()
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		b.Skip("MYSQL_DSN not set")
	}
	ctx := b.Context()
	// go-sql-driver asks a server without TLS for its RSA key unbidden;
	// caduceus does so only when told to.
	gsd := dsn + sep(dsn) + "parseTime=true"
	dsn += sep(dsn) + "allowPublicKeyRetrieval=true"
	native, err := mysql.Connect(ctx, dsn)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = native.Close(context.Background()) })
	side := &mysqlSide{native: native}
	for _, d := range []struct{ name, driver, dsn string }{
		{"database-sql-caduceus", "caduceus-mysql", dsn},
		{"go-sql-driver", "mysql", gsd},
		{"go-sql-driver-interpolate", "mysql", gsd + "&interpolateParams=true"},
	} {
		db, err := sql.Open(d.driver, d.dsn)
		if err != nil {
			b.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		db.SetConnMaxLifetime(0)
		if err := db.PingContext(ctx); err != nil {
			b.Fatal(err)
		}
		side.drivers = append(side.drivers, namedDB{d.name, db})
		b.Cleanup(func() { _ = db.Close() })
	}
	return side
}

func sep(dsn string) string {
	if strings.Contains(dsn, "?") {
		return "&"
	}
	return "?"
}

func (s *mysqlSide) run(b *testing.B, native, std func(b *testing.B, ctx context.Context)) {
	contenders := []mysqlContender{{"caduceus", native}}
	for _, d := range s.drivers {
		contenders = append(contenders, mysqlContender{d.name, func(b *testing.B, ctx context.Context) {
			s.db = d.db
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

// mysqlFixture creates a table of n rows: an id, a name, a time and an
// amount, the columns a typical read decodes.
func mysqlFixture(b *testing.B, c *mysql.Conn, n int) {
	b.Helper()
	ctx := b.Context()
	for _, sql := range []string{
		"DROP TABLE IF EXISTS bench_customers",
		"CREATE TABLE bench_customers (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL, created DATETIME(6) NOT NULL, amount DOUBLE NOT NULL)",
	} {
		if _, err := c.Exec(ctx, sql); err != nil {
			b.Fatal(err)
		}
	}
	var values strings.Builder
	for i := 1; i <= n; i++ {
		if values.Len() > 0 {
			values.WriteByte(',')
		}
		fmt.Fprintf(&values, "(%d,'customer-%d','2026-01-02 03:04:05.%06d',%d.5)", i, i, i, i)
	}
	if _, err := c.Exec(ctx, "INSERT INTO bench_customers VALUES "+values.String()); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkMySQLQueryRow(b *testing.B) {
	s := mysqlConnections(b)
	mysqlFixture(b, s.native, 1000)
	const q = "SELECT id, name, created, amount FROM bench_customers WHERE id = ?"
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
			if err := s.db.QueryRowContext(ctx, q, i%1000+1).Scan(&id, &name, &at, &amount); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func benchmarkMySQLRows(b *testing.B, n int, withArg bool) {
	s := mysqlConnections(b)
	mysqlFixture(b, s.native, n)
	q := "SELECT id, name, created, amount FROM bench_customers"
	var args []any
	if withArg {
		q += " WHERE id > ?"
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
			rows, err := s.db.QueryContext(ctx, q, args...)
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

func BenchmarkMySQLRows1000Text(b *testing.B)   { benchmarkMySQLRows(b, 1000, false) }
func BenchmarkMySQLRows1000Binary(b *testing.B) { benchmarkMySQLRows(b, 1000, true) }
func BenchmarkMySQLRows10(b *testing.B)         { benchmarkMySQLRows(b, 10, true) }

func BenchmarkMySQLExec(b *testing.B) {
	s := mysqlConnections(b)
	mysqlFixture(b, s.native, 1000)
	const q = "UPDATE bench_customers SET amount = ? WHERE id = ?"
	s.run(b, func(b *testing.B, ctx context.Context) {
		for i := 0; b.Loop(); i++ {
			if _, err := s.native.Exec(ctx, q, float64(i), i%1000+1); err != nil {
				b.Fatal(err)
			}
		}
	}, func(b *testing.B, ctx context.Context) {
		for i := 0; b.Loop(); i++ {
			if _, err := s.db.ExecContext(ctx, q, float64(i), i%1000+1); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkMySQLTransaction is a read and a write in a transaction.
func BenchmarkMySQLTransaction(b *testing.B) {
	s := mysqlConnections(b)
	mysqlFixture(b, s.native, 1000)
	const (
		read  = "SELECT amount FROM bench_customers WHERE id = ?"
		write = "UPDATE bench_customers SET amount = ? WHERE id = ?"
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
		for i := 0; b.Loop(); i++ {
			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			id := i%1000 + 1
			if err := tx.QueryRowContext(ctx, read, id).Scan(&amount); err != nil {
				b.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, write, amount+1, id); err != nil {
				b.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
