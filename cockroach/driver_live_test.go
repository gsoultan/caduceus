// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cockroach

import (
	"context"
	"database/sql"
	"errors"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gsoultan/caduceus"
	"github.com/gsoultan/caduceus/wire"
)

func liveURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("COCKROACH_URL")
	if url == "" {
		t.Skip("COCKROACH_URL is not set")
	}
	return url
}

func liveConn(t *testing.T) *caduceus.Conn {
	t.Helper()
	conn, err := Connect(t.Context(), liveURL(t), caduceus.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	return conn
}

func mustExec(t *testing.T, conn *caduceus.Conn, queries ...string) {
	t.Helper()
	for _, q := range queries {
		if _, err := conn.Exec(t.Context(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

// TestLiveConnectAsks30 checks that a connection from ParseConfig is one
// dial, and that one from the plain string still works after the second.
func TestLiveConnectAsks30(t *testing.T) {
	url := liveURL(t)
	config, err := ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	if config.MaxProtocolVersion != wire.Protocol30 {
		t.Fatalf("MaxProtocolVersion = %v", config.MaxProtocolVersion)
	}
	pinned, err := ParseConfig(url + "&max_protocol_version=3.2")
	if err == nil && pinned.MaxProtocolVersion != wire.Protocol32 {
		t.Errorf("an explicit max_protocol_version was replaced: %v", pinned.MaxProtocolVersion)
	}
	for _, connect := range []func() (*caduceus.Conn, error){
		func() (*caduceus.Conn, error) { return Connect(t.Context(), url, caduceus.Options{}) },
		func() (*caduceus.Conn, error) { return caduceus.Connect(t.Context(), url, caduceus.Options{}) },
	} {
		conn, err := connect()
		if err != nil {
			t.Fatal(err)
		}
		var v string
		if err := conn.QueryRow(t.Context(), "SELECT version()").Scan(&v); err != nil || !strings.Contains(v, "CockroachDB") {
			t.Errorf("version() = %q, %v", v, err)
		}
		conn.Close(context.Background())
	}
}

// TestLiveDriver runs what package caduceus offers that CockroachDB has:
// its types both ways, arrays, COPY FROM, batches, pipelines, prepared
// statements, savepoints, a pool and database/sql.
func TestLiveDriver(t *testing.T) {
	ctx := t.Context()
	conn := liveConn(t)
	mustExec(t, conn,
		"DROP TABLE IF EXISTS crdb_types",
		"DROP TYPE IF EXISTS crdb_mood",
		"CREATE TYPE crdb_mood AS ENUM ('sad', 'happy')",
		`CREATE TABLE crdb_types (
			id INT8 PRIMARY KEY DEFAULT unique_rowid(),
			i2 INT2, i4 INT4, f4 FLOAT4, f8 FLOAT8, d DECIMAL(30, 10), s STRING, b BYTES, ok BOOL,
			u UUID, day DATE, ts TIMESTAMP, tz TIMESTAMPTZ, iv INTERVAL, j JSONB, ip INET,
			ints INT8[], strs STRING[], mood crdb_mood, tod TIME, bits VARBIT)`,
	)
	at := time.Date(2026, 12, 4, 10, 30, 15, 123456000, time.UTC)
	ip := netip.MustParseAddr("192.0.2.7")
	var id int64
	err := conn.QueryRow(ctx, `INSERT INTO crdb_types (i2, i4, f4, f8, d, s, b, ok, u, day, ts, tz, iv, j, ip, ints, strs, mood, tod, bits)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20) RETURNING id`,
		int16(-7), int32(70000), float32(1.5), 2.25, "12345678901234567890.0123456789", "héllo", []byte{0, 1, 0xff}, true,
		"6ba7b810-9dad-11d1-80b4-00c04fd430c8", at, at, at, 90*time.Minute, `{"a": [1, 2]}`, ip,
		[]int64{1, 2, 3}, []string{"x", "y,z", `q"`}, "happy", "10:30:15", "1011",
	).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	var (
		i2         int16
		i4         int32
		f4         float32
		f8         float64
		d, s, u, j string
		b          []byte
		ok         bool
		day, ts    time.Time
		tz         time.Time
		iv         time.Duration
		gotIP      netip.Addr
		ints       []int64
		strs       []string
		mood, tod  string
		bits       string
	)
	err = conn.QueryRow(ctx, "SELECT i2, i4, f4, f8, d, s, b, ok, u, day, ts, tz, iv, j, ip, ints, strs, mood, tod, bits FROM crdb_types WHERE id = $1", id).
		Scan(&i2, &i4, &f4, &f8, &d, &s, &b, &ok, &u, &day, &ts, &tz, &iv, &j, &gotIP, &ints, &strs, &mood, &tod, &bits)
	if err != nil {
		t.Fatal(err)
	}
	if i2 != -7 || i4 != 70000 || f4 != 1.5 || f8 != 2.25 || d != "12345678901234567890.0123456789" || s != "héllo" ||
		string(b) != "\x00\x01\xff" || !ok || u != "6ba7b810-9dad-11d1-80b4-00c04fd430c8" {
		t.Errorf("scalars: %v %v %v %v %v %q %v %v %v", i2, i4, f4, f8, d, s, b, ok, u)
	}
	if !day.Equal(time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)) || !ts.Equal(at) || !tz.Equal(at) || iv != 90*time.Minute {
		t.Errorf("times: %v %v %v %v", day, ts, tz, iv)
	}
	if j != `{"a": [1, 2]}` || gotIP != ip || len(ints) != 3 || ints[2] != 3 || len(strs) != 3 || strs[1] != "y,z" || strs[2] != `q"` ||
		mood != "happy" || tod != "10:30:15" || bits != "1011" {
		t.Errorf("the rest: %s %v %v %q %s %s %s", j, gotIP, ints, strs, mood, tod, bits)
	}

	// COPY FROM, then a batch and a pipeline reading it back.
	n, err := conn.CopyFrom(ctx, []string{"crdb_types"}, []string{"i4", "s"},
		caduceus.CopyFromSlice(500, func(i int) ([]any, error) { return []any{int32(i), "row"}, nil }))
	if err != nil || n != 500 {
		t.Fatalf("CopyFrom = %d, %v", n, err)
	}
	batch, err := conn.SendBatch(ctx, []caduceus.Query{
		{SQL: "SELECT count(*) FROM crdb_types WHERE s = $1", Arguments: []any{"row"}},
		{SQL: "UPDATE crdb_types SET ok = true WHERE i4 < $1", Arguments: []any{int32(10)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var count int64
	if err := batch.QueryRow().Scan(&count); err != nil || count != 500 {
		t.Errorf("batch count = %d, %v", count, err)
	}
	if tag, err := batch.Exec(); err != nil || tag.RowsAffected() != 10 {
		t.Errorf("batch update = %v, %v", tag, err)
	}
	if err := batch.Close(); err != nil {
		t.Fatal(err)
	}
	pipe, err := conn.SendPipeline(ctx, []caduceus.Query{
		{SQL: "SELECT count(*) FROM crdb_types WHERE ok"},
		{SQL: "SELECT max(i4) FROM crdb_types WHERE s = 'row'"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var max int32
	if err := pipe.QueryRow().Scan(&count); err != nil || count != 11 {
		t.Errorf("pipeline count = %d, %v", count, err)
	}
	if err := pipe.QueryRow().Scan(&max); err != nil || max != 499 {
		t.Errorf("pipeline max = %d, %v", max, err)
	}
	if err := pipe.Close(); err != nil {
		t.Fatal(err)
	}

	// A prepared statement, run by name, and still run after the table it
	// reads changes.
	if _, err := conn.Prepare(ctx, "by_i4", "SELECT s FROM crdb_types WHERE i4 = $1"); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, "by_i4", int32(42)).Scan(&s); err != nil || s != "row" {
		t.Errorf("prepared = %q, %v", s, err)
	}
	mustExec(t, conn, "ALTER TABLE crdb_types ADD COLUMN extra STRING")
	if err := conn.QueryRow(ctx, "SELECT s FROM crdb_types WHERE i4 = $1", int32(43)).Scan(&s); err != nil || s != "row" {
		t.Errorf("after ALTER TABLE: %q, %v", s, err)
	}

	// A savepoint rolled back inside a transaction.
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM crdb_types WHERE i4 = 1"); err != nil {
		t.Fatal(err)
	}
	sp, err := tx.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sp.Exec(ctx, "SELECT 1/0"); err == nil {
		t.Fatal("1/0 worked")
	}
	if err := sp.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM crdb_types WHERE i4 = 1").Scan(&count); err != nil || count != 0 {
		t.Errorf("after the savepoint: %d, %v", count, err)
	}

	// A pool and database/sql.
	pool, err := NewPool(ctx, liveURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM crdb_types").Scan(&count); err != nil || count != 500 {
		t.Errorf("pool: %d, %v", count, err)
	}
	db, err := OpenDB(liveURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.QueryRowContext(ctx, "SELECT d FROM crdb_types WHERE id = $1", id).Scan(&d); err != nil || d != "12345678901234567890.0123456789" {
		t.Errorf("database/sql: %q, %v", d, err)
	}
}

// TestLiveRetries makes CockroachDB fail transactions with 40001 and checks
// that ExecuteTx runs them again until they commit.
func TestLiveRetries(t *testing.T) {
	ctx := t.Context()
	url := liveURL(t)
	conn := liveConn(t)
	mustExec(t, conn,
		"DROP TABLE IF EXISTS crdb_counter",
		"CREATE TABLE crdb_counter (id INT8 PRIMARY KEY, n INT8)",
		"INSERT INTO crdb_counter VALUES (1, 0)",
	)

	// force_error fails the first two runs with 40001, after their update.
	var runs int
	err := ExecuteTx(ctx, conn, caduceus.TxOptions{}, func(tx *caduceus.Tx) error {
		runs++
		if _, err := tx.Exec(ctx, "UPDATE crdb_counter SET n = n + 1 WHERE id = 1"); err != nil {
			return err
		}
		if runs <= 2 {
			_, err := tx.Exec(ctx, "SELECT crdb_internal.force_error('40001', 'try again')")
			return err
		}
		return nil
	})
	if err != nil || runs != 3 {
		t.Fatalf("ExecuteTx = %v after %d runs", err, runs)
	}

	// A bound on the retries.
	err = Retrier{MaxRetries: 2}.ExecuteTx(ctx, conn, caduceus.TxOptions{}, func(tx *caduceus.Tx) error {
		_, err := tx.Exec(ctx, "SELECT crdb_internal.force_error('40001', 'try again')")
		return err
	})
	var limit *RetryLimitError
	if !errors.As(err, &limit) || limit.Retries != 2 || !IsRetryable(err) {
		t.Fatalf("with MaxRetries 2: %v", err)
	}

	// fn's own error is returned once, and the transaction rolled back.
	mine := errors.New("mine")
	runs = 0
	err = ExecuteTx(ctx, conn, caduceus.TxOptions{}, func(tx *caduceus.Tx) error {
		runs++
		if _, err := tx.Exec(ctx, "UPDATE crdb_counter SET n = 1000 WHERE id = 1"); err != nil {
			return err
		}
		return mine
	})
	if !errors.Is(err, mine) || runs != 1 {
		t.Fatalf("fn's error: %v after %d runs", err, runs)
	}

	// Read-modify-write from many connections at once: every increment
	// lands, though most transactions conflict.
	pool, err := NewPool(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db, err := OpenDB(url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const workers, each = 6, 10
	var wg sync.WaitGroup
	var retried atomic.Int64
	errs := make(chan error, 2*workers)
	for w := range 2 * workers {
		wg.Go(func() {
			for range each {
				var err error
				if w%2 == 0 {
					first := true
					err = ExecuteTx(ctx, pool, caduceus.TxOptions{}, func(tx *caduceus.Tx) error {
						if !first {
							retried.Add(1)
						}
						first = false
						var n int64
						if err := tx.QueryRow(ctx, "SELECT n FROM crdb_counter WHERE id = 1").Scan(&n); err != nil {
							return err
						}
						_, err := tx.Exec(ctx, "UPDATE crdb_counter SET n = $1 WHERE id = 1", n+1)
						return err
					})
				} else {
					first := true
					err = ExecuteSQLTx(ctx, db, nil, func(tx *sql.Tx) error {
						if !first {
							retried.Add(1)
						}
						first = false
						var n int64
						if err := tx.QueryRowContext(ctx, "SELECT n FROM crdb_counter WHERE id = 1").Scan(&n); err != nil {
							return err
						}
						_, err := tx.ExecContext(ctx, "UPDATE crdb_counter SET n = $1 WHERE id = 1", n+1)
						return err
					})
				}
				if err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	var n int64
	if err := conn.QueryRow(ctx, "SELECT n FROM crdb_counter WHERE id = 1").Scan(&n); err != nil || n != 1+2*workers*each {
		t.Fatalf("counter = %d, %v; want %d", n, err, 1+2*workers*each)
	}
	t.Logf("%d retries", retried.Load())
}

// TestLiveAsOf reads the past.
func TestLiveAsOf(t *testing.T) {
	ctx := t.Context()
	conn := liveConn(t)
	mustExec(t, conn,
		"DROP TABLE IF EXISTS crdb_past",
		"CREATE TABLE crdb_past (id INT8 PRIMARY KEY, v STRING)",
		"INSERT INTO crdb_past VALUES (1, 'old')",
	)
	var before time.Time
	if err := conn.QueryRow(ctx, "SELECT now()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	mustExec(t, conn, "UPDATE crdb_past SET v = 'new' WHERE id = 1")

	var v string
	if err := ReadAsOf(ctx, conn, At(before.Add(10*time.Millisecond)), func(tx *caduceus.Tx) error {
		return tx.QueryRow(ctx, "SELECT v FROM crdb_past WHERE id = 1").Scan(&v)
	}); err != nil || v != "old" {
		t.Fatalf("At: %q, %v", v, err)
	}
	if err := conn.QueryRow(ctx, "SELECT v FROM crdb_past "+At(before.Add(10*time.Millisecond)).Clause()+" WHERE id = 1").Scan(&v); err != nil || v != "old" {
		t.Fatalf("At as a clause: %q, %v", v, err)
	}
	// Ago and FollowerRead read times this table may not have had yet; they
	// only have to be accepted.
	for _, at := range []AsOf{Ago(10 * time.Millisecond), FollowerRead()} {
		err := ReadAsOf(ctx, conn, at, func(tx *caduceus.Tx) error {
			_, err := tx.Exec(ctx, "SELECT 1")
			return err
		})
		if err != nil {
			t.Errorf("%v: %v", at, err)
		}
	}
	if _, err := conn.Exec(ctx, "SELECT v FROM crdb_past "+MaxStaleness(10*time.Second).Clause()+" WHERE id = 1"); err != nil {
		t.Errorf("MaxStaleness: %v", err)
	}
	db, err := OpenDB(liveURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := ReadSQLAsOf(ctx, db, At(before.Add(10*time.Millisecond)), func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, "SELECT v FROM crdb_past WHERE id = 1").Scan(&v)
	}); err != nil || v != "old" {
		t.Fatalf("ReadSQLAsOf: %q, %v", v, err)
	}
	if err := ReadAsOf(ctx, conn, AsOf{}, func(*caduceus.Tx) error { return nil }); err == nil {
		t.Error("the zero AsOf was accepted")
	}
}
