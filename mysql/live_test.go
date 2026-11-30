// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"os"
	"strings"
	"testing"
	"time"
)

// The live tests run against the server MYSQL_URL names, MySQL or MariaDB,
// and are skipped without it. The account needs to create tables and
// procedures in the URL's database.

func liveURL(t testing.TB) string {
	t.Helper()
	url := os.Getenv("MYSQL_URL")
	if url == "" {
		t.Skip("MYSQL_URL not set")
	}
	return url
}

func connect(t testing.TB) *Conn {
	t.Helper()
	return connectWith(t, liveURL(t))
}

func connectWith(t testing.TB, url string) *Conn {
	t.Helper()
	c, err := Connect(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// withParam adds a parameter to a URL.
func withParam(url, param string) string {
	if strings.Contains(url, "?") {
		return url + "&" + param
	}
	return url + "?" + param
}

func TestLiveScalars(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	// Every query runs twice, as text without arguments and as a prepared
	// statement with one, so that both protocols decode every type.
	cases := []struct {
		expr string
		dest func() any
		want any
	}{
		{"CAST(-5 AS SIGNED)", func() any { return new(int64) }, int64(-5)},
		{"CAST(18446744073709551615 AS UNSIGNED)", func() any { return new(uint64) }, uint64(math.MaxUint64)},
		{"CAST(127 AS SIGNED)", func() any { return new(int8) }, int8(127)},
		{"1.5e0", func() any { return new(float64) }, 1.5},
		{"CAST(12.25 AS DECIMAL(10,2))", func() any { return new(string) }, "12.25"},
		{"CAST(12.25 AS DECIMAL(10,2))", func() any { return new(float64) }, 12.25},
		{"'héllo'", func() any { return new(string) }, "héllo"},
		{"X'00ff'", func() any { return new([]byte) }, []byte{0, 0xff}},
		{"TRUE", func() any { return new(bool) }, true},
		{"DATE '2024-02-29'", func() any { return new(time.Time) }, time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC)},
		{"TIMESTAMP '2024-02-29 13:14:15.123456'", func() any { return new(time.Time) }, time.Date(2024, 2, 29, 13, 14, 15, 123456000, time.UTC)},
		{"CAST('-838:59:59' AS TIME)", func() any { return new(time.Duration) }, -(838*time.Hour + 59*time.Minute + 59*time.Second)},
		{"CAST('01:02:03.5' AS TIME(1))", func() any { return new(string) }, "01:02:03.5"},
		{"CAST(7 AS SIGNED)", func() any { return new(string) }, "7"},
		{"YEAR('2024-01-01')", func() any { return new(int) }, 2024},
	}
	for _, tc := range cases {
		for _, prepared := range []bool{false, true} {
			sql := "SELECT " + tc.expr
			var args []any
			if prepared {
				sql += ", ?"
				args = []any{1}
			}
			dest := tc.dest()
			targets := []any{dest}
			if prepared {
				targets = append(targets, nil)
			}
			if err := c.QueryRow(ctx, sql, args...).Scan(targets...); err != nil {
				t.Errorf("%s (prepared %v): %v", tc.expr, prepared, err)
				continue
			}
			got := deref(dest)
			if !equal(got, tc.want) {
				t.Errorf("%s (prepared %v): got %#v, want %#v", tc.expr, prepared, got, tc.want)
			}
		}
	}
}

func deref(p any) any {
	switch v := p.(type) {
	case *int64:
		return *v
	case *uint64:
		return *v
	case *int8:
		return *v
	case *int:
		return *v
	case *float64:
		return *v
	case *string:
		return *v
	case *[]byte:
		return *v
	case *bool:
		return *v
	case *time.Time:
		return *v
	case *time.Duration:
		return *v
	}
	return nil
}

func equal(a, b any) bool {
	if x, ok := a.([]byte); ok {
		y, _ := b.([]byte)
		return string(x) == string(y)
	}
	if x, ok := a.(time.Time); ok {
		return x.Equal(b.(time.Time))
	}
	return a == b
}

func TestLiveRoundTrip(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	mustExec(t, c, "DROP TABLE IF EXISTS caduceus_types")
	mustExec(t, c, `CREATE TABLE caduceus_types (
		id BIGINT AUTO_INCREMENT PRIMARY KEY,
		i INT, u INT UNSIGNED, b BIGINT UNSIGNED, f FLOAT, d DOUBLE, n DECIMAL(20,4),
		s VARCHAR(100), t TEXT, bin VARBINARY(100), dt DATETIME(6), da DATE, tm TIME(6),
		j JSON, e ENUM('a','b'), bit BIT(1))`)
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP TABLE IF EXISTS caduceus_types") })
	when := time.Date(2025, 11, 30, 4, 5, 6, 789000000, time.UTC)
	res, err := c.Exec(ctx, "INSERT INTO caduceus_types (i,u,b,f,d,n,s,t,bin,dt,da,tm,j,e,bit) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
		-42, uint32(4000000000), uint64(math.MaxUint64), float32(1.5), 2.25, "12345.6789",
		"it's", strings.Repeat("x", 300), []byte{1, 2, 0}, when, when, 26*time.Hour+time.Microsecond,
		`{"a": 1}`, "b", true)
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 1 || res.LastInsertID == 0 {
		t.Fatalf("result %+v", res)
	}
	mustExec(t, c, "INSERT INTO caduceus_types () VALUES ()")
	for _, prepared := range []bool{false, true} {
		query := "SELECT i,u,b,f,d,n,s,t,bin,dt,da,tm,j,e,bit FROM caduceus_types ORDER BY id"
		var args []any
		if prepared {
			query = strings.Replace(query, "ORDER BY", "WHERE id > ? ORDER BY", 1)
			args = []any{0}
		}
		rows, err := c.Query(ctx, query, args...)
		if err != nil {
			t.Fatal(err)
		}
		if !rows.Next() {
			t.Fatalf("no row: %v", rows.Err())
		}
		var (
			i        int
			u        uint32
			b        uint64
			f        float32
			d        float64
			n, s, tx string
			bin      []byte
			dt, da   time.Time
			tm       time.Duration
			j, e     string
			bit      bool
		)
		if err := rows.Scan(&i, &u, &b, &f, &d, &n, &s, &tx, &bin, &dt, &da, &tm, &j, &e, &bit); err != nil {
			t.Fatalf("prepared %v: %v", prepared, err)
		}
		if i != -42 || u != 4000000000 || b != math.MaxUint64 || f != 1.5 || d != 2.25 || n != "12345.6789" ||
			s != "it's" || len(tx) != 300 || string(bin) != "\x01\x02\x00" || !dt.Equal(when) ||
			!da.Equal(time.Date(2025, 11, 30, 0, 0, 0, 0, time.UTC)) || tm != 26*time.Hour+time.Microsecond ||
			!strings.Contains(j, `"a"`) || e != "b" || !bit {
			t.Errorf("prepared %v: got %v %v %v %v %v %v %q %d %v %v %v %v %v %v %v", prepared, i, u, b, f, d, n, s, len(tx), bin, dt, da, tm, j, e, bit)
		}
		if !rows.Next() {
			t.Fatal("no second row")
		}
		var (
			ni  sql.NullInt64
			ns  *string
			nb  []byte
			nt  sql.NullTime
			any any
		)
		if err := rows.Scan(&ni, nil, nil, nil, nil, nil, &ns, nil, &nb, &nt, nil, nil, &any, nil, nil); err != nil {
			t.Fatalf("prepared %v nulls: %v", prepared, err)
		}
		if ni.Valid || ns != nil || nb != nil || nt.Valid || any != nil {
			t.Errorf("prepared %v: NULLs read as %v %v %v %v %v", prepared, ni, ns, nb, nt, any)
		}
		var plain string
		err = rows.Scan(nil, nil, nil, nil, nil, nil, &plain, nil, nil, nil, nil, nil, nil, nil, nil)
		if err == nil {
			t.Error("NULL into a string did not fail")
		}
		if rows.Next() {
			t.Error("a third row")
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func mustExec(t testing.TB, c *Conn, sql string, args ...any) Result {
	t.Helper()
	res, err := c.Exec(t.Context(), sql, args...)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return res
}

func TestLiveServerError(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	for _, args := range [][]any{nil, {1}} {
		sql := "SELECT * FROM caduceus_no_such_table"
		if args != nil {
			sql += " WHERE 1 = ?"
		}
		_, err := c.Query(ctx, sql, args...)
		var e *Error
		if !errors.As(err, &e) || e.Code != ErrCodeNoSuchTable || e.SQLState != "42S02" {
			t.Fatalf("got %v", err)
		}
	}
	// The connection is still good.
	var one int
	if err := c.QueryRow(ctx, "SELECT ?", 1).Scan(&one); err != nil || one != 1 {
		t.Fatal(err, one)
	}
	if err := c.QueryRow(ctx, "SELECT 1 FROM DUAL WHERE 1 = 0").Scan(&one); !errors.Is(err, ErrNoRows) {
		t.Fatalf("got %v", err)
	}
	// An error in the middle of the rows.
	rows, err := c.Query(ctx, "SELECT CAST(x AS UNSIGNED) FROM (SELECT '1' AS x UNION ALL SELECT 'a') t WHERE 1 = 1")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	_ = rows.Close()
	if c.Busy() {
		t.Fatal("busy after Close")
	}
}

func TestLiveTransaction(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	mustExec(t, c, "DROP TABLE IF EXISTS caduceus_tx")
	mustExec(t, c, "CREATE TABLE caduceus_tx (id INT PRIMARY KEY) ENGINE=InnoDB")
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP TABLE IF EXISTS caduceus_tx") })

	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Begin(ctx); !errors.Is(err, ErrInTransaction) {
		t.Fatalf("nested Begin: %v", err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO caduceus_tx VALUES (?)", 1); err != nil {
		t.Fatal(err)
	}
	if c.status&statusInTrans == 0 {
		t.Fatal("the server reports no transaction after the first statement")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("second Rollback: %v", err)
	}
	if err := tx.Commit(ctx); !errors.Is(err, ErrTxDone) {
		t.Fatalf("Commit after Rollback: %v", err)
	}
	var n int
	if err := c.QueryRow(ctx, "SELECT COUNT(*) FROM caduceus_tx").Scan(&n); err != nil || n != 0 {
		t.Fatalf("rolled back row is there: %v %d", err, n)
	}

	tx, err = c.BeginTx(ctx, TxOptions{Isolation: "SERIALIZABLE"})
	if err != nil {
		t.Fatal(err)
	}
	var level string
	if err := tx.QueryRow(ctx, "SELECT @@transaction_isolation").Scan(&level); err != nil {
		// MariaDB before 11.1 calls it tx_isolation.
		if err := tx.QueryRow(ctx, "SELECT @@tx_isolation").Scan(&level); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(ctx, "INSERT INTO caduceus_tx VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.QueryRow(ctx, "SELECT COUNT(*) FROM caduceus_tx").Scan(&n); err != nil || n != 1 {
		t.Fatalf("committed row missing: %v %d", err, n)
	}
	// A transaction that runs nothing sends nothing, and leaves none open.
	tx, _ = c.Begin(ctx)
	if err := tx.Commit(ctx); err != nil || c.InTransaction() {
		t.Fatalf("empty transaction: %v %v", err, c.InTransaction())
	}
}

func TestLiveMultipleResults(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	mustExec(t, c, "DROP PROCEDURE IF EXISTS caduceus_two")
	mustExec(t, c, "CREATE PROCEDURE caduceus_two(IN n INT) BEGIN SELECT n; SELECT n + 1, 'x'; END")
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP PROCEDURE IF EXISTS caduceus_two") })
	for _, args := range [][]any{nil, {5}} {
		sql := "CALL caduceus_two(5)"
		if args != nil {
			sql = "CALL caduceus_two(?)"
		}
		rows, err := c.Query(ctx, sql, args...)
		if err != nil {
			t.Fatal(err)
		}
		var got []int
		for {
			for rows.Next() {
				var n int
				dest := []any{&n}
				if len(rows.Columns()) == 2 {
					dest = append(dest, nil)
				}
				if err := rows.Scan(dest...); err != nil {
					t.Fatal(err)
				}
				got = append(got, n)
			}
			if !rows.NextResultSet() {
				break
			}
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 || got[0] != 5 || got[1] != 6 {
			t.Fatalf("got %v", got)
		}
		// Exec skips every result.
		if _, err := c.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
		// Close before reading anything.
		rows, err = c.Query(ctx, sql, args...)
		if err != nil {
			t.Fatal(err)
		}
		if err := rows.Close(); err != nil || c.Busy() {
			t.Fatal(err, c.Busy())
		}
	}
}

func TestLiveCancel(t *testing.T) {
	c := connect(t)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.Exec(ctx, "SELECT SLEEP(5)")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("the deadline did not interrupt the query")
	}
	if !c.IsClosed() {
		t.Fatal("an interrupted connection was left open")
	}
	// A context that is never done costs nothing and interrupts nothing.
	c = connect(t)
	ctx, cancel = context.WithCancel(t.Context())
	for range 100 {
		if _, err := c.Exec(ctx, "DO 1"); err != nil {
			t.Fatal(err)
		}
	}
	cancel()
	if _, err := c.Exec(ctx, "DO 1"); !errors.Is(err, context.Canceled) || c.IsClosed() {
		t.Fatalf("a cancelled context: %v, closed %v", err, c.IsClosed())
	}
}

func TestLiveStatementCache(t *testing.T) {
	c := connectWith(t, withParam(liveURL(t), "statementCacheCapacity=2"))
	ctx := t.Context()
	for i := range 10 {
		var n int
		sql := "SELECT ? + " + string(rune('0'+i%4))
		if err := c.QueryRow(ctx, sql, 1).Scan(&n); err != nil || n != 1+i%4 {
			t.Fatal(err, n)
		}
	}
	var open int
	if err := c.QueryRow(ctx, "SELECT VARIABLE_VALUE FROM performance_schema.session_status WHERE VARIABLE_NAME = 'Prepared_stmt_count'").Scan(&open); err != nil {
		// Not every server has the table; the cache's own count suffices.
		open = len(c.cache.byText)
	}
	if len(c.cache.byText) != 2 {
		t.Fatalf("cache holds %d", len(c.cache.byText))
	}

	// Without a cache nothing stays prepared.
	u := connectWith(t, withParam(liveURL(t), "statementCacheCapacity=-1"))
	for range 3 {
		var n int
		if err := u.QueryRow(ctx, "SELECT ?", 3).Scan(&n); err != nil || n != 3 {
			t.Fatal(err, n)
		}
		if _, err := u.Exec(ctx, "DO ?", 1); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := u.QueryRow(ctx, "SELECT COUNT(*) FROM performance_schema.prepared_statements_instances WHERE OWNER_THREAD_ID = PS_CURRENT_THREAD_ID()").Scan(&count); err == nil && count != 0 {
		t.Fatalf("%d statements left prepared", count)
	}
}

func TestLiveResetSession(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	var n int
	if err := c.QueryRow(ctx, "SELECT ?", 1).Scan(&n); err != nil {
		t.Fatal(err)
	}
	mustExec(t, c, "SET @caduceus = 7")
	if err := c.ResetSession(ctx); err != nil {
		t.Fatal(err)
	}
	var v sql.NullInt64
	if err := c.QueryRow(ctx, "SELECT @caduceus").Scan(&v); err != nil || v.Valid {
		t.Fatalf("variable survived: %v %v", err, v)
	}
	// The statement the server dropped is prepared again.
	if err := c.QueryRow(ctx, "SELECT ?", 2).Scan(&n); err != nil || n != 2 {
		t.Fatal(err, n)
	}
}

// TestLiveDroppedStatement: a statement the server has dropped behind the
// cache's back, as a proxy that resets the session does, is prepared again and
// run once more, instead of failing every call with "unknown prepared
// statement handler".
func TestLiveDroppedStatement(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	var n int
	if err := c.QueryRow(ctx, "SELECT ? + 1", 1).Scan(&n); err != nil {
		t.Fatal(err)
	}
	s := c.cache.get("SELECT ? + 1")
	if err := c.simple(ctx, comResetConnection); err != nil {
		t.Fatal(err)
	}
	if c.cache.get("SELECT ? + 1") != s {
		t.Fatal("setup: the cache lost the statement")
	}
	if err := c.QueryRow(ctx, "SELECT ? + 1", 2).Scan(&n); err != nil || n != 3 {
		t.Fatalf("QueryRow: %v %d", err, n)
	}
	_ = c.simple(ctx, comResetConnection)
	if _, err := c.Exec(ctx, "SELECT ? + 1", 2); err != nil {
		t.Fatalf("Exec: %v", err)
	}
}

func TestLiveLargeValue(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	var max int
	if err := c.QueryRow(ctx, "SELECT @@max_allowed_packet").Scan(&max); err != nil {
		t.Fatal(err)
	}
	if max < 40<<20 {
		t.Skipf("max_allowed_packet is %d", max)
	}
	// Over 16 MiB, a packet's limit, both ways.
	big := strings.Repeat("abcdefgh", 20<<20/8)
	for _, prepared := range []bool{false, true} {
		var got string
		var err error
		if prepared {
			err = c.QueryRow(ctx, "SELECT CONCAT(?, '')", big).Scan(&got)
		} else {
			err = c.QueryRow(ctx, "SELECT REPEAT('abcdefgh', 20 * 1024 * 1024 / 8)").Scan(&got)
		}
		if err != nil || got != big {
			t.Fatalf("prepared %v: %v, %d bytes", prepared, err, len(got))
		}
	}
}

func TestLiveLogins(t *testing.T) {
	base := liveURL(t)
	for _, url := range strings.Fields(os.Getenv("MYSQL_LOGIN_URLS")) {
		t.Run(url[:strings.IndexByte(url, ':')+1], func(t *testing.T) {
			c := connectWith(t, url)
			if err := c.Ping(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
	// Over plain TCP, with TLS off.
	c := connectWith(t, withParam(base, "tls=disable&allowPublicKeyRetrieval=true"))
	if c.caps&clientSSL != 0 {
		t.Fatal("TLS used with tls=disable")
	}
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestLiveParams(t *testing.T) {
	c := connectWith(t, withParam(liveURL(t), "sql_mode='ANSI_QUOTES'&time_zone='%2B02:00'"))
	var mode, zone string
	if err := c.QueryRow(t.Context(), "SELECT @@sql_mode, @@time_zone").Scan(&mode, &zone); err != nil {
		t.Fatal(err)
	}
	if mode != "ANSI_QUOTES" || zone != "+02:00" {
		t.Fatalf("got %q %q", mode, zone)
	}
}

func TestLiveMultiStatements(t *testing.T) {
	c := connect(t)
	if _, err := c.Exec(t.Context(), "DO 1; DO 2"); err == nil {
		t.Fatal("two statements ran without multiStatements")
	}
	m := connectWith(t, withParam(liveURL(t), "multiStatements=true"))
	res, err := m.Exec(t.Context(), "SET @a = 1; SET @b = 2")
	if err != nil {
		t.Fatal(err, res)
	}
}
