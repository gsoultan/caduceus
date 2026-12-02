// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package benchmarks

import (
	"context"
	"database/sql"
	"os"
	"strconv"
	"testing"
	"time"

	chgo "github.com/ClickHouse/clickhouse-go/v2"
	chgodriver "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	cadch "github.com/gsoultan/caduceus/clickhouse"
	_ "github.com/gsoultan/caduceus/clickhouse/stdlib"
)

// caduceus/clickhouse against ClickHouse/clickhouse-go v2, the ClickHouse
// driver Go programs use, over the native protocol, on one connection with
// one caller, neither compressing.
//
// Each runs twice: through its own API, and through database/sql.
//
// CLICKHOUSE_DSN is a clickhouse-go URL, such as
// clickhouse://default:secret@127.0.0.1:9000/default, which caduceus reads
// too.

type clickhouseSide struct {
	native *cadch.Conn
	chgo   chgodriver.Conn
	// db is what the database/sql closures use, switched between drivers
	// by run.
	db      *sql.DB
	drivers []clickhouseDB
}

type clickhouseDB struct {
	name string
	db   *sql.DB
}

func clickhouseConnections(b *testing.B) *clickhouseSide {
	b.Helper()
	dsn := os.Getenv("CLICKHOUSE_DSN")
	if dsn == "" {
		b.Skip("CLICKHOUSE_DSN not set")
	}
	ctx := b.Context()
	native, err := cadch.Connect(ctx, dsn)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = native.Close(context.Background()) })
	options, err := chgo.ParseDSN(dsn)
	if err != nil {
		b.Fatal(err)
	}
	options.MaxOpenConns, options.MaxIdleConns = 1, 1
	other, err := chgo.Open(options)
	if err != nil {
		b.Fatal(err)
	}
	if err := other.Ping(ctx); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = other.Close() })
	side := &clickhouseSide{native: native, chgo: other}
	for _, d := range []struct{ name, driver string }{
		{"database-sql-caduceus", "caduceus-clickhouse"},
		{"database-sql-clickhouse-go", "clickhouse"},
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
		side.drivers = append(side.drivers, clickhouseDB{d.name, db})
		b.Cleanup(func() { _ = db.Close() })
	}
	return side
}

// run runs each contender: caduceus and clickhouse-go through their own
// APIs, then each through database/sql.
func (s *clickhouseSide) run(b *testing.B, native, other, std func(b *testing.B, ctx context.Context)) {
	type contender struct {
		name string
		run  func(b *testing.B, ctx context.Context)
	}
	contenders := []contender{{"caduceus", native}, {"clickhouse-go", other}}
	for _, d := range s.drivers {
		contenders = append(contenders, contender{d.name, func(b *testing.B, ctx context.Context) {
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

// clickhouseFixture creates a table of n rows: an id, a name, a time and an
// amount, the columns a typical read decodes.
func clickhouseFixture(b *testing.B, c *cadch.Conn, n int) {
	b.Helper()
	ctx := b.Context()
	for _, q := range []string{
		"DROP TABLE IF EXISTS bench_customers",
		"CREATE TABLE bench_customers (id Int64, name String, created DateTime64(6), amount Float64) ENGINE = MergeTree ORDER BY id",
		"INSERT INTO bench_customers SELECT number + 1, concat('customer-', toString(number + 1)), toDateTime64('2026-01-02 03:04:05', 6) + toIntervalMicrosecond(number), number + 1.5 FROM numbers(?)",
		// One part, merged now: a merge in the background would slow
		// whichever contender it ran under.
		"OPTIMIZE TABLE bench_customers FINAL",
	} {
		var args []any
		if q[0] == 'I' {
			args = []any{n}
		}
		if _, err := c.Exec(ctx, q, args...); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClickHouseQueryRow(b *testing.B) {
	s := clickhouseConnections(b)
	clickhouseFixture(b, s.native, 1000)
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
			if err := s.chgo.QueryRow(ctx, q, i%1000+1).Scan(&id, &name, &at, &amount); err != nil {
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

// benchmarkClickHouseRows reads n rows: of the table when n is 1000, of a
// generated result of the same columns otherwise, which leaves the server
// no storage to read and the drivers all the time.
func benchmarkClickHouseRows(b *testing.B, n int) {
	s := clickhouseConnections(b)
	clickhouseFixture(b, s.native, 1000)
	q := "SELECT id, name, created, amount FROM bench_customers"
	if n != 1000 {
		q = "SELECT toInt64(number) AS id, concat('customer-', toString(number)) AS name, " +
			"toDateTime64('2026-01-02 03:04:05', 6) + toIntervalMicrosecond(number) AS created, " +
			"number + 1.5 AS amount FROM numbers(" + strconv.Itoa(n) + ")"
	}
	var (
		id     int64
		name   string
		at     time.Time
		amount float64
	)
	check := func(b *testing.B, count int, err error) {
		if err != nil || count != n {
			b.Fatal(err, count)
		}
	}
	s.run(b, func(b *testing.B, ctx context.Context) {
		for b.Loop() {
			rows, err := s.native.Query(ctx, q)
			if err != nil {
				b.Fatal(err)
			}
			count := 0
			for rows.Next() {
				if err := rows.Scan(&id, &name, &at, &amount); err != nil {
					b.Fatal(err)
				}
				count++
			}
			check(b, count, rows.Close())
		}
	}, func(b *testing.B, ctx context.Context) {
		for b.Loop() {
			rows, err := s.chgo.Query(ctx, q)
			if err != nil {
				b.Fatal(err)
			}
			count := 0
			for rows.Next() {
				if err := rows.Scan(&id, &name, &at, &amount); err != nil {
					b.Fatal(err)
				}
				count++
			}
			err = rows.Err()
			if cerr := rows.Close(); err == nil {
				err = cerr
			}
			check(b, count, err)
		}
	}, func(b *testing.B, ctx context.Context) {
		for b.Loop() {
			rows, err := s.db.QueryContext(ctx, q)
			if err != nil {
				b.Fatal(err)
			}
			count := 0
			for rows.Next() {
				if err := rows.Scan(&id, &name, &at, &amount); err != nil {
					b.Fatal(err)
				}
				count++
			}
			err = rows.Err()
			if cerr := rows.Close(); err == nil {
				err = cerr
			}
			check(b, count, err)
		}
	})
}

func BenchmarkClickHouseRows1000(b *testing.B)   { benchmarkClickHouseRows(b, 1000) }
func BenchmarkClickHouseRows100000(b *testing.B) { benchmarkClickHouseRows(b, 100000) }

// BenchmarkClickHouseInsert loads 10,000 rows in one block into a table of
// the Null engine, which keeps nothing: what is measured is the drivers'
// encoding and the server's decoding, not its storage.
func BenchmarkClickHouseInsert(b *testing.B) {
	s := clickhouseConnections(b)
	ctx := b.Context()
	for _, q := range []string{
		"DROP TABLE IF EXISTS bench_sink",
		"CREATE TABLE bench_sink (id Int64, name String, created DateTime64(6), amount Float64) ENGINE = Null",
	} {
		if _, err := s.native.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	const rows = 10000
	names := make([]string, rows)
	for i := range names {
		names[i] = "customer-" + strconv.Itoa(i)
	}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	s.run(b, func(b *testing.B, ctx context.Context) {
		for b.Loop() {
			batch, err := s.native.PrepareBatch(ctx, "INSERT INTO bench_sink")
			if err != nil {
				b.Fatal(err)
			}
			for i := range rows {
				if err := batch.Append(int64(i), names[i], at, float64(i)+0.5); err != nil {
					b.Fatal(err)
				}
			}
			if _, err := batch.Send(); err != nil {
				b.Fatal(err)
			}
		}
	}, func(b *testing.B, ctx context.Context) {
		for b.Loop() {
			batch, err := s.chgo.PrepareBatch(ctx, "INSERT INTO bench_sink")
			if err != nil {
				b.Fatal(err)
			}
			for i := range rows {
				if err := batch.Append(int64(i), names[i], at, float64(i)+0.5); err != nil {
					b.Fatal(err)
				}
			}
			if err := batch.Send(); err != nil {
				b.Fatal(err)
			}
		}
	}, func(b *testing.B, ctx context.Context) {
		for b.Loop() {
			tx, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				b.Fatal(err)
			}
			stmt, err := tx.PrepareContext(ctx, "INSERT INTO bench_sink")
			if err != nil {
				b.Fatal(err)
			}
			for i := range rows {
				if _, err := stmt.ExecContext(ctx, int64(i), names[i], at, float64(i)+0.5); err != nil {
					b.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
