// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func TestLiveRoundTrip(t *testing.T) {
	c := liveConn(t)
	ctx := context.Background()
	c.Exec(ctx, "DROP TABLE caduceus_types PURGE")
	if _, err := c.Exec(ctx, `CREATE TABLE caduceus_types (
		id NUMBER(10) PRIMARY KEY,
		v VARCHAR2(4000), nv NVARCHAR2(200), ch CHAR(5),
		n NUMBER, nfrac NUMBER(20,6), f BINARY_FLOAT, d BINARY_DOUBLE,
		dt DATE, ts TIMESTAMP(9), tstz TIMESTAMP WITH TIME ZONE, tsltz TIMESTAMP WITH LOCAL TIME ZONE,
		r RAW(100), c CLOB, nc NCLOB, b BLOB, ids INTERVAL DAY TO SECOND, iym INTERVAL YEAR TO MONTH,
		ok BOOLEAN)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Exec(context.Background(), "DROP TABLE caduceus_types PURGE") })

	ts := time.Date(2026, 12, 4, 13, 14, 15, 123456789, time.UTC)
	tz := time.Date(2026, 6, 1, 8, 0, 0, 1000, time.FixedZone("+05:30", 5*3600+30*60))
	bigText := strings.Repeat("Ωmega ", 20000) // 140 KB
	bigBlob := bytes.Repeat([]byte{0, 1, 2, 3, 254, 255}, 30000)
	res, err := c.Exec(ctx, `INSERT INTO caduceus_types (id, v, nv, ch, n, nfrac, f, d, dt, ts, tstz, r, c, nc, b, ok)
		VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9, :10, :11, :12, :13, :14, :15, :16)`,
		1, "héllo wörld ✓", "ünïcödé 日本", "ab", int64(math.MaxInt64), Number("-12345.678901"), float32(1.5), 2.25,
		ts, ts, tz, []byte{1, 2, 3}, bigText, "nclob ✓", bigBlob, true)
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 1 {
		t.Fatalf("affected %d", res.RowsAffected)
	}
	if _, err := c.Exec(ctx, "INSERT INTO caduceus_types (id) VALUES (:1)", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, "UPDATE caduceus_types SET ids = INTERVAL '3 04:05:06.5' DAY TO SECOND, iym = INTERVAL '2-3' YEAR TO MONTH, tsltz = :1 WHERE id = 1", ts); err != nil {
		t.Fatal(err)
	}

	var (
		v, nv, ch, ctext, nc string
		n                    int64
		nfrac                Number
		f                    float32
		d                    float64
		dt, tsv, tstz, tsltz time.Time
		r, b                 []byte
		ids                  time.Duration
		iym                  IntervalYM
		ok                   bool
	)
	err = c.QueryRow(ctx, `SELECT v, nv, ch, n, nfrac, f, d, dt, ts, tstz, tsltz, r, c, nc, b, ids, iym, ok
		FROM caduceus_types WHERE id = :1`, 1).Scan(&v, &nv, &ch, &n, &nfrac, &f, &d, &dt, &tsv, &tstz, &tsltz, &r, &ctext, &nc, &b, &ids, &iym, &ok)
	if err != nil {
		t.Fatal(err)
	}
	check := func(name string, got, want any) {
		t.Helper()
		if got != want {
			t.Errorf("%s: got %v, want %v", name, got, want)
		}
	}
	check("v", v, "héllo wörld ✓")
	check("nv", nv, "ünïcödé 日本")
	check("ch", ch, "ab   ")
	check("n", n, int64(math.MaxInt64))
	check("nfrac", nfrac, Number("-12345.678901"))
	check("f", f, float32(1.5))
	check("d", d, 2.25)
	check("dt", dt, ts.Truncate(time.Second))
	check("ts", tsv, ts)
	if !tstz.Equal(tz) {
		t.Errorf("tstz: got %v, want %v", tstz, tz)
	}
	if _, off := tstz.Zone(); off != 5*3600+30*60 {
		t.Errorf("tstz offset %d", off)
	}
	t.Logf("tsltz %v", tsltz)
	check("r", string(r), "\x01\x02\x03")
	check("clob", ctext == bigText, true)
	check("nclob", nc, "nclob ✓")
	check("blob", bytes.Equal(b, bigBlob), true)
	check("ids", ids, 3*24*time.Hour+4*time.Hour+5*time.Minute+6*time.Second+500*time.Millisecond)
	check("iym", iym, IntervalYM{2, 3})
	check("ok", ok, true)

	// The NULL row.
	var pv *string
	var pn *int64
	var pc *string
	var pb []byte
	if err := c.QueryRow(ctx, "SELECT v, n, c, b FROM caduceus_types WHERE id = 2").Scan(&pv, &pn, &pc, &pb); err != nil {
		t.Fatal(err)
	}
	if pv != nil || pn != nil || pc != nil || pb != nil {
		t.Errorf("NULLs: %v %v %v %v", pv, pn, pc, pb)
	}
	// Empty string is NULL in Oracle.
	var e *string
	if err := c.QueryRow(ctx, "SELECT :1 FROM DUAL", "").Scan(&e); err != nil {
		t.Fatal(err)
	}
	if e != nil {
		t.Errorf("empty string came back as %q", *e)
	}

	// Values gives natural types.
	rows, err := c.Query(ctx, "SELECT id, n, nfrac, d, dt FROM caduceus_types ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		vals, _ := rows.Values()
		t.Logf("%#v", vals)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	cols := rows.Columns()
	if cols[0].Name != "ID" || cols[0].DatabaseTypeName() != "NUMBER" || cols[3].DatabaseTypeName() != "BINARY_DOUBLE" {
		t.Errorf("columns %+v", cols)
	}
}

func TestLiveNumbers(t *testing.T) {
	c := liveConn(t)
	ctx := context.Background()
	for _, s := range []string{"0", "1", "-1", "100", "-100", "0.5", "-0.5", "0.001", "123456789012345678901234567890",
		"-123456789012345678901234567890", "1E+125", "1E-130", "3.14159265358979323846264338327950288", "99", "-99", "0.01", "-0.000123"} {
		var got Number
		if err := c.QueryRow(ctx, "SELECT TO_NUMBER(:1) FROM DUAL", s).Scan(&got); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		var back string
		if err := c.QueryRow(ctx, "SELECT TO_CHAR(:1, 'TM9') FROM DUAL", Number(s)).Scan(&back); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		t.Logf("%s -> %s / %s", s, got, back)
	}
	for _, f := range []float64{0, 1.5, -2.75, 1e-10, 123456.789, math.MaxFloat64 / 1e300} {
		var got float64
		if err := c.QueryRow(ctx, "SELECT :1 FROM DUAL", f).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != f {
			t.Errorf("%v came back %v", f, got)
		}
	}
}

func TestLiveErrorsAndTx(t *testing.T) {
	c := liveConn(t)
	ctx := context.Background()
	_, err := c.Exec(ctx, "SELECT * FROM no_such_table")
	if !IsCode(err, CodeTableNotFound) {
		t.Fatalf("got %v", err)
	}
	var e *Error
	if !errors.As(err, &e) || e.Position == 0 {
		t.Errorf("error position: %+v", e)
	}
	// The connection is still usable.
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	c.Exec(ctx, "DROP TABLE caduceus_tx PURGE")
	if _, err := c.Exec(ctx, "CREATE TABLE caduceus_tx (id NUMBER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Exec(context.Background(), "DROP TABLE caduceus_tx PURGE") })
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Exec(ctx, "INSERT INTO caduceus_tx VALUES (1)")
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var n int
	c.QueryRow(ctx, "SELECT COUNT(*) FROM caduceus_tx").Scan(&n)
	if n != 0 {
		t.Fatalf("rolled back row is there: %d", n)
	}
	err = c.BeginFunc(ctx, func(tx *Tx) error {
		for i := range 3 {
			if _, err := tx.Exec(ctx, "INSERT INTO caduceus_tx VALUES (:1)", i); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	c.QueryRow(ctx, "SELECT COUNT(*) FROM caduceus_tx").Scan(&n)
	if n != 3 {
		t.Fatalf("%d rows", n)
	}
	_, err = c.Exec(ctx, "INSERT INTO caduceus_tx VALUES (1)")
	if !IsCode(err, CodeUniqueViolation) {
		t.Fatalf("got %v", err)
	}
	if err := c.QueryRow(ctx, "SELECT 1 FROM DUAL WHERE 1 = 0").Scan(&n); !errors.Is(err, ErrNoRows) {
		t.Fatalf("got %v", err)
	}
}

func TestLivePLSQL(t *testing.T) {
	c := liveConn(t)
	ctx := context.Background()
	var s string
	var n int64
	var when time.Time
	_, err := c.Exec(ctx, "BEGIN :1 := UPPER(:2); :3 := :4 * 2; :5 := TIMESTAMP '2026-01-02 03:04:05 +00:00'; END;",
		Out{Dest: &s}, "abc", Out{Dest: &n}, 21, Out{Dest: &when})
	if err != nil {
		t.Fatal(err)
	}
	if s != "ABC" || n != 42 || !when.Equal(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)) {
		t.Fatalf("got %q %d %v", s, n, when)
	}
	inout := 5
	if _, err := c.Exec(ctx, "BEGIN :1 := :1 + 1; END;", Out{Dest: &inout, In: true}); err != nil {
		t.Fatal(err)
	}
	if inout != 6 {
		t.Fatalf("in out %d", inout)
	}
	_, err = c.Exec(ctx, "BEGIN RAISE_APPLICATION_ERROR(-20001, 'boom'); END;")
	if !IsCode(err, 20001) {
		t.Fatalf("got %v", err)
	}
}

func TestLiveContextCancel(t *testing.T) {
	c := liveConn(t)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := c.Exec(ctx, "BEGIN DBMS_SESSION.SLEEP(5); END;")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}
