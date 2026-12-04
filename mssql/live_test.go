// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"math"
	"os"
	"strings"
	"testing"
	"time"
)

// The live tests run against the server MSSQL_URL names and are skipped
// without it. The login needs to create tables in its default database.

func connect(t testing.TB) *Conn {
	t.Helper()
	url := os.Getenv("MSSQL_URL")
	if url == "" {
		t.Skip("MSSQL_URL not set")
	}
	c, err := Connect(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func exec(t testing.TB, c *Conn, sql string, args ...any) Result {
	t.Helper()
	r, err := c.Exec(t.Context(), sql, args...)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return r
}

func TestLiveScalars(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	when := time.Date(2026, 1, 2, 3, 4, 5, 123456700, time.UTC)
	cases := []struct {
		expr string
		dest func() any
		want any
	}{
		{"CAST(255 AS tinyint)", func() any { return new(int64) }, int64(255)},
		{"CAST(-32768 AS smallint)", func() any { return new(int64) }, int64(-32768)},
		{"CAST(-2147483648 AS int)", func() any { return new(int32) }, int32(math.MinInt32)},
		{"CAST(9223372036854775807 AS bigint)", func() any { return new(int64) }, int64(math.MaxInt64)},
		{"CAST(1 AS bit)", func() any { return new(bool) }, true},
		{"CAST(1.5 AS real)", func() any { return new(float32) }, float32(1.5)},
		{"CAST(-2.25 AS float)", func() any { return new(float64) }, -2.25},
		{"CAST(12.3400 AS decimal(10,4))", func() any { return new(string) }, "12.3400"},
		{"CAST(-0.05 AS decimal(5,2))", func() any { return new(string) }, "-0.05"},
		{"CAST(12345678901234567890123456789012345678 AS decimal(38,0))", func() any { return new(string) }, "12345678901234567890123456789012345678"},
		{"CAST(18446744073709551615 AS decimal(20,0))", func() any { return new(uint64) }, uint64(math.MaxUint64)},
		{"CAST(42.00 AS decimal(5,2))", func() any { return new(int) }, 42},
		{"CAST(1.25 AS decimal(5,2))", func() any { return new(float64) }, 1.25},
		{"CAST(-922337203685477.5808 AS money)", func() any { return new(string) }, "-922337203685477.5808"},
		{"CAST(12.5 AS smallmoney)", func() any { return new(float64) }, 12.5},
		{"CAST('2026-01-02' AS date)", func() any { return new(time.Time) }, time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)},
		{"CAST('0001-01-01' AS date)", func() any { return new(time.Time) }, time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"CAST('9999-12-31 23:59:59.9999999' AS datetime2(7))", func() any { return new(time.Time) }, time.Date(9999, 12, 31, 23, 59, 59, 999999900, time.UTC)},
		{"CAST('2026-01-02 03:04:05.1234567' AS datetime2(7))", func() any { return new(time.Time) }, when},
		{"CAST('2026-01-02 03:04:05.12' AS datetime2(2))", func() any { return new(time.Time) }, time.Date(2026, 1, 2, 3, 4, 5, 120000000, time.UTC)},
		{"CAST('2026-01-02 03:04:05.997' AS datetime)", func() any { return new(time.Time) }, time.Date(2026, 1, 2, 3, 4, 5, 997000000, time.UTC)},
		{"CAST('1753-01-01 00:00:00.003' AS datetime)", func() any { return new(time.Time) }, time.Date(1753, 1, 1, 0, 0, 0, 3000000, time.UTC)},
		{"CAST('2026-01-02 03:04' AS smalldatetime)", func() any { return new(time.Time) }, time.Date(2026, 1, 2, 3, 4, 0, 0, time.UTC)},
		{"CAST('13:14:15.5' AS time(1))", func() any { return new(string) }, "13:14:15.5"},
		{"CAST('2026-01-02 03:04:05.5 +05:30' AS datetimeoffset(1))", func() any { return new(string) }, "2026-01-02 03:04:05.5 +05:30"},
		{"N'日本語 ✓ 𝄞'", func() any { return new(string) }, "日本語 ✓ 𝄞"},
		{"CAST('caf' + CHAR(233) + ' ' + CHAR(128) AS varchar(10))", func() any { return new(string) }, "café €"},
		{"CAST(N'naïve' COLLATE Latin1_General_100_CI_AS_SC_UTF8 AS varchar(20))", func() any { return new(string) }, "naïve"},
		{"CAST('abc' AS char(5))", func() any { return new(string) }, "abc  "},
		{"CAST(N'' AS nvarchar(5))", func() any { return new(string) }, ""},
		{"0x0102ff", func() any { return new([]byte) }, []byte{1, 2, 0xff}},
		{"CAST('6F9619FF-8B86-D011-B42D-00C04FC964FF' AS uniqueidentifier)", func() any { return new(string) }, "6F9619FF-8B86-D011-B42D-00C04FC964FF"},
		{"CAST(N'<a>x</a>' AS xml)", func() any { return new(string) }, "<a>x</a>"},
		{"CAST(42 AS sql_variant)", func() any { return new(int64) }, int64(42)},
		{"CAST(N'variant' AS sql_variant)", func() any { return new(string) }, "variant"},
		{"CAST(1.5 AS decimal(4,2))", func() any { return new(any) }, "1.50"},
		{"CAST(7 AS int)", func() any { return new(any) }, int64(7)},
		{"REPLICATE(CAST(N'x' AS nvarchar(max)), 5000)", func() any { return new(string) }, strings.Repeat("x", 5000)},
		{"CAST('long' AS varchar(max))", func() any { return new(string) }, "long"},
		{"CAST('' AS varbinary(max))", func() any { return new([]byte) }, []byte{}},
		{"CAST('text' AS text)", func() any { return new(string) }, "text"},
		{"CAST(N'ntext' AS ntext)", func() any { return new(string) }, "ntext"},
	}
	for _, tc := range cases {
		for _, withArg := range []bool{false, true} {
			sql := "SELECT " + tc.expr
			var args []any
			if withArg {
				sql += " WHERE @p1 = 1"
				args = []any{1}
			}
			dest := tc.dest()
			if err := c.QueryRow(ctx, sql, args...).Scan(dest); err != nil {
				t.Errorf("%s: %v", sql, err)
				continue
			}
			got := deref(dest)
			if !equal(got, tc.want) {
				t.Errorf("%s: got %#v, want %#v", sql, got, tc.want)
			}
		}
	}
}

func deref(p any) any {
	switch v := p.(type) {
	case *int64:
		return *v
	case *int32:
		return *v
	case *int:
		return *v
	case *uint64:
		return *v
	case *bool:
		return *v
	case *float32:
		return *v
	case *float64:
		return *v
	case *string:
		return *v
	case *[]byte:
		return *v
	case *time.Time:
		return *v
	case *any:
		return *v
	}
	return p
}

func equal(a, b any) bool {
	if x, ok := a.([]byte); ok {
		y, ok := b.([]byte)
		return ok && bytes.Equal(x, y) && (x == nil) == (y == nil)
	}
	if x, ok := a.(time.Time); ok {
		y, ok := b.(time.Time)
		return ok && x.Equal(y)
	}
	return a == b
}

func TestLiveRoundTrip(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	exec(t, c, "DROP TABLE IF EXISTS caduceus_rt")
	exec(t, c, `CREATE TABLE caduceus_rt (
		id int IDENTITY PRIMARY KEY, i bigint NULL, f float NULL, b bit NULL,
		s nvarchar(100) NULL, big nvarchar(max) NULL, bin varbinary(max) NULL,
		at datetime2(7) NULL, d decimal(20,0) NULL, u uniqueidentifier NULL)`)
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP TABLE IF EXISTS caduceus_rt") })
	when := time.Date(2026, 3, 4, 5, 6, 7, 800000000, time.UTC)
	long := strings.Repeat("ü", 70000)
	blob := bytes.Repeat([]byte{0, 1, 2, 3}, 50000)
	r := exec(t, c, "INSERT INTO caduceus_rt (i, f, b, s, big, bin, at, d) VALUES (@p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8)",
		int64(-5), 2.5, true, "héllo", long, blob, when, uint64(math.MaxUint64))
	if r.RowsAffected != 1 {
		t.Errorf("affected %d", r.RowsAffected)
	}
	exec(t, c, "INSERT INTO caduceus_rt (i, f, b, s, big, bin, at, d) VALUES (@p1, @p2, @p3, @p4, @p5, @p6, @p7, @p8)",
		nil, nil, nil, nil, nil, []byte(nil), nil, nil)
	var (
		i   sql.NullInt64
		f   sql.NullFloat64
		b   sql.NullBool
		s   sql.NullString
		big *string
		bin []byte
		at  sql.NullTime
		d   *uint64
	)
	rows, err := c.Query(ctx, "SELECT i, f, b, s, big, bin, at, d FROM caduceus_rt ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal("no row", rows.Err())
	}
	if err := rows.Scan(&i, &f, &b, &s, &big, &bin, &at, &d); err != nil {
		t.Fatal(err)
	}
	if i.Int64 != -5 || f.Float64 != 2.5 || !b.Bool || s.String != "héllo" || big == nil || *big != long || !bytes.Equal(bin, blob) || !at.Time.Equal(when) || d == nil || *d != math.MaxUint64 {
		t.Errorf("got %v %v %v %v %v %d %v %v", i, f, b, s, big != nil, len(bin), at, d)
	}
	if !rows.Next() {
		t.Fatal("no second row", rows.Err())
	}
	if err := rows.Scan(&i, &f, &b, &s, &big, &bin, &at, &d); err != nil {
		t.Fatal(err)
	}
	if i.Valid || f.Valid || b.Valid || s.Valid || big != nil || bin != nil || at.Valid || d != nil {
		t.Errorf("NULLs read as %v %v %v %v %v %v %v %v", i, f, b, s, big, bin, at, d)
	}
	if rows.Next() {
		t.Error("a third row")
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	// NBCROW: a wide row, mostly NULL.
	var cols []string
	for n := range 40 {
		if n%7 == 0 {
			cols = append(cols, "1")
		} else {
			cols = append(cols, "CAST(NULL AS int)")
		}
	}
	rows, err = c.Query(ctx, "SELECT "+strings.Join(cols, ", "))
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal(rows.Err())
	}
	for n, v := range rows.RawValues() {
		if (v != nil) != (n%7 == 0) {
			t.Errorf("column %d: %v", n, v)
		}
	}
	_ = rows.Close()
}

func TestLiveNamedArgs(t *testing.T) {
	c := connect(t)
	var a, b int64
	err := c.QueryRow(t.Context(), "SELECT @x, @p2", NamedArg{Name: "x", Value: 3}, 4).Scan(&a, &b)
	if err != nil || a != 3 || b != 4 {
		t.Fatal(err, a, b)
	}
	if _, err := c.Exec(t.Context(), "SELECT 1", NamedArg{Name: "x; DROP", Value: 1}); err == nil {
		t.Fatal("an invalid name was accepted")
	}
}

func TestLiveServerError(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	var serverErr *Error
	_, err := c.Exec(ctx, "SELECT * FROM caduceus_none")
	if !errors.As(err, &serverErr) || serverErr.Number != ErrNumInvalidObject {
		t.Fatalf("got %v", err)
	}
	_, err = c.Exec(ctx, "SELECT * FROM caduceus_none WHERE 1 = @p1", 1)
	if !errors.As(err, &serverErr) || serverErr.Number != ErrNumInvalidObject {
		t.Fatalf("got %v", err)
	}
	// An error in the middle of the rows.
	rows, err := c.Query(ctx, "SELECT 1 / (2 - n) FROM (VALUES (1), (2), (3)) v(n)")
	if err == nil {
		for rows.Next() {
		}
		err = rows.Close()
	}
	if !errors.As(err, &serverErr) || serverErr.Number != 8134 {
		t.Fatalf("got %v", err)
	}
	var n int
	if err := c.QueryRow(ctx, "SELECT @p1", 5).Scan(&n); err != nil || n != 5 {
		t.Fatal("the connection did not recover", err)
	}
	if err := c.QueryRow(ctx, "SELECT 1 WHERE 1 = 0").Scan(&n); !errors.Is(err, ErrNoRows) {
		t.Fatalf("got %v", err)
	}
}

func TestLiveTransaction(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	exec(t, c, "DROP TABLE IF EXISTS caduceus_tx")
	exec(t, c, "CREATE TABLE caduceus_tx (id int PRIMARY KEY)")
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "DROP TABLE IF EXISTS caduceus_tx") })
	count := func() (n int) {
		t.Helper()
		if err := c.QueryRow(ctx, "SELECT COUNT(*) FROM caduceus_tx").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	// Begun with a batch, rolled back.
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO caduceus_tx VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if c.TransactionDescriptor() == [8]byte{} {
		t.Fatal("no transaction descriptor")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n := count(); n != 0 {
		t.Fatalf("rolled back, yet %d rows", n)
	}
	// Begun before an RPC, committed.
	tx, _ = c.BeginTx(ctx, TxOptions{Isolation: "SERIALIZABLE"})
	if _, err := tx.Exec(ctx, "INSERT INTO caduceus_tx VALUES (@p1)", 2); err != nil {
		t.Fatal(err)
	}
	var level int
	if err := tx.QueryRow(ctx, "SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID").Scan(&level); err != nil || level != 4 {
		t.Fatalf("isolation %d %v", level, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal("rollback after commit", err)
	}
	if err := tx.Commit(ctx); !errors.Is(err, ErrTxDone) {
		t.Fatalf("got %v", err)
	}
	if n := count(); n != 1 {
		t.Fatalf("committed, yet %d rows", n)
	}
	if err := c.QueryRow(ctx, "SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID").Scan(&level); err != nil || level != 2 {
		t.Fatalf("isolation after the transaction %d %v", level, err)
	}
	// A first statement that does not compile leaves the transaction to
	// begin with the next one.
	tx, _ = c.Begin(ctx)
	if _, err := tx.Exec(ctx, "INSERT INTO caduceus_tx VALUES ("); err == nil {
		t.Fatal("a syntax error was accepted")
	}
	if _, err := tx.Exec(ctx, "INSERT INTO caduceus_tx VALUES (3)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n := count(); n != 1 {
		t.Fatalf("rolled back, yet %d rows", n)
	}
	// A transaction the server aborted rolls back quietly.
	tx, _ = c.Begin(ctx)
	if _, err := tx.Exec(ctx, "SET XACT_ABORT ON; INSERT INTO caduceus_tx VALUES (2)"); err == nil {
		t.Fatal("a duplicate key was accepted")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	exec(t, c, "SET XACT_ABORT OFF")
	if c.InTransaction() {
		t.Fatal("still in a transaction")
	}
	// Nothing ran: nothing is sent.
	tx, _ = c.Begin(ctx)
	if _, err := c.Begin(ctx); !errors.Is(err, ErrInTransaction) {
		t.Fatalf("got %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestLiveMultipleResults(t *testing.T) {
	c := connect(t)
	rows, err := c.Query(t.Context(), "SELECT 1 AS a; SELECT N'two' AS b, 3 AS c; DECLARE @x int = 1; SELECT 4")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for {
		for rows.Next() {
			values, err := rows.Values()
			if err != nil {
				t.Fatal(err)
			}
			for _, v := range values {
				switch v := v.(type) {
				case int64:
					got = append(got, string(rune('0'+v)))
				case string:
					got = append(got, v)
				}
			}
		}
		if !rows.NextResultSet() {
			break
		}
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "1,two,3,4" {
		t.Fatalf("got %v", got)
	}
	r := exec(t, c, "DECLARE @t TABLE (n int); INSERT INTO @t VALUES (1), (2); SELECT * FROM @t; UPDATE @t SET n = 3")
	if r.RowsAffected != 4 {
		t.Fatalf("affected %d", r.RowsAffected)
	}
}

func TestLiveCancel(t *testing.T) {
	c := connect(t)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.Exec(ctx, "WAITFOR DELAY '00:00:05'")
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 2*time.Second {
		t.Fatalf("got %v after %v", err, time.Since(start))
	}
	if !c.IsClosed() {
		t.Fatal("an interrupted connection stayed open")
	}
}

func TestLiveBusy(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	rows, err := c.Query(ctx, "SELECT n FROM (VALUES (1), (2)) v(n)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, "SELECT 1"); !errors.Is(err, ErrConnBusy) {
		t.Fatalf("got %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if !c.IsClosed() && c.Busy() {
		t.Fatal("still busy")
	}
	exec(t, c, "SELECT 1")
}

func TestLiveStatementCache(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	var n int
	for i := range 3 {
		if err := c.QueryRow(ctx, "SELECT @p1 + 1", i).Scan(&n); err != nil || n != i+1 {
			t.Fatal(err, n)
		}
	}
	s := c.cache.get("SELECT @p1 + 1")
	if s == nil || s.handle == 0 {
		t.Fatal("not cached")
	}
	// Arguments of another type prepare it again, and let the old go in
	// the same request.
	old := s.handle
	if err := c.QueryRow(ctx, "SELECT @p1 + 1", 1.5).Scan(&n); err == nil {
		t.Fatal("2.5 scanned into an int")
	}
	if s = c.cache.get("SELECT @p1 + 1"); s == nil || s.handle == old || len(c.unprep) != 0 {
		t.Fatalf("statement %v, unprepare queue %v", s, c.unprep)
	}
	if _, err := c.Exec(ctx, "EXEC sp_execute @p1, 1", old); err == nil {
		t.Fatal("the old handle still runs")
	}
	var f float64
	if err := c.QueryRow(ctx, "SELECT @p1 * 2", 1.5).Scan(&f); err != nil || f != 3 || len(c.unprep) != 0 {
		t.Fatal(err, f, c.unprep)
	}
	// A handle the server dropped is prepared again.
	s = c.cache.get("SELECT @p1 * 2")
	exec(t, c, "EXEC sp_unprepare @p1", s.handle)
	if err := c.QueryRow(ctx, "SELECT @p1 * 2", 2.0).Scan(&f); err != nil || f != 4 {
		t.Fatal(err, f)
	}
	r := exec(t, c, "SELECT @p1 * 3", 1)
	if r.RowsAffected != 0 {
		t.Fatalf("a SELECT changed %d rows", r.RowsAffected)
	}
}

func TestLiveResetSession(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	exec(t, c, "CREATE TABLE #caduceus_tmp (n int)")
	var n int
	if err := c.QueryRow(ctx, "SELECT @p1", 1).Scan(&n); err != nil {
		t.Fatal(err)
	}
	c.ResetSession()
	_, err := c.Exec(ctx, "SELECT * FROM #caduceus_tmp")
	var serverErr *Error
	if !errors.As(err, &serverErr) || serverErr.Number != ErrNumInvalidObject {
		t.Fatalf("the temporary table survived the reset: %v", err)
	}
	// The reset unprepared the statement, which runs prepared afresh, in
	// one round trip rather than failing on the old handle first.
	if err := c.QueryRow(ctx, "SELECT @p1", 2).Scan(&n); err != nil || n != 2 {
		t.Fatal(err, n)
	}
	if s := c.cache.get("SELECT @p1"); s == nil || s.handle == 0 {
		t.Fatal("not prepared again")
	}
}

func TestLiveLargeResult(t *testing.T) {
	c := connect(t)
	rows, err := c.Query(t.Context(), "SELECT TOP 50000 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), REPLICATE(N'é', 100) FROM sys.all_columns a CROSS JOIN sys.all_columns b")
	if err != nil {
		t.Fatal(err)
	}
	want := int64(0)
	var n int64
	var s string
	for rows.Next() {
		if err := rows.Scan(&n, &s); err != nil {
			t.Fatal(err)
		}
		want++
		if n != want || len(s) != 200 {
			t.Fatalf("row %d: %d %d", want, n, len(s))
		}
	}
	if err := rows.Close(); err != nil || want != 50000 {
		t.Fatal(err, want)
	}
}

func TestLiveMaxValueSize(t *testing.T) {
	url := os.Getenv("MSSQL_URL")
	if url == "" {
		t.Skip("MSSQL_URL not set")
	}
	config, err := ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.MaxValueSize = 1000
	c, err := ConnectConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(t.Context())
	var s string
	if err := c.QueryRow(t.Context(), "SELECT REPLICATE(CAST('x' AS varchar(max)), 2000)").Scan(&s); err == nil {
		t.Fatal("a value beyond MaxValueSize was read")
	}
}

// A DateTimeOffset stores what go-mssqldb stored for a time.Time: the wall
// time at the value's own offset in a column without one, and the instant with
// its offset in a datetimeoffset column.
func TestLiveDateTimeOffset(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	at := time.Date(2024, 1, 2, 3, 4, 5, 123456700, time.FixedZone("", 7*3600))
	var dt, dt2, dto, text string
	err := c.QueryRow(ctx, `SELECT
		CONVERT(nvarchar(30), CAST(@p1 AS datetime), 121),
		CONVERT(nvarchar(30), CAST(@p1 AS datetime2(7)), 121),
		CONVERT(nvarchar(40), @p1, 121),
		CAST(@p1 AS nvarchar(40))`, DateTimeOffset(at)).Scan(&dt, &dt2, &dto, &text)
	if err != nil {
		t.Fatal(err)
	}
	for _, got := range []struct{ name, got, want string }{
		{"datetime", dt, "2024-01-02 03:04:05.123"},
		{"datetime2", dt2, "2024-01-02 03:04:05.1234567"},
		{"datetimeoffset", dto, "2024-01-02 03:04:05.1234567 +07:00"},
		{"nvarchar", text, "2024-01-02 03:04:05.1234567 +07:00"},
	} {
		if got.got != got.want {
			t.Errorf("%s: %q, want %q", got.name, got.got, got.want)
		}
	}
}
