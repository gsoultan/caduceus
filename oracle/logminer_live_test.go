// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// TestLiveLogMiner needs ORACLE_URL (the user that makes changes) and
// ORACLE_LOGMINER_URL (a common user with LogMiner's privileges, connected
// to the same pluggable database); ORACLE_CDB_URL, if set, is used to turn
// on supplemental logging in the root.
func TestLiveLogMiner(t *testing.T) {
	mineURL := os.Getenv("ORACLE_LOGMINER_URL")
	if mineURL == "" {
		t.Skip("ORACLE_LOGMINER_URL is not set")
	}
	app := liveConn(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if u := os.Getenv("ORACLE_CDB_URL"); u != "" {
		root, err := Connect(ctx, u)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := root.Exec(ctx, "ALTER DATABASE ADD SUPPLEMENTAL LOG DATA"); err != nil && !IsCode(err, 32588) {
			t.Fatal(err)
		}
		root.Close(ctx)
	}
	var schema string
	app.QueryRow(ctx, "SELECT USER FROM DUAL").Scan(&schema)
	app.Exec(ctx, "DROP TABLE caduceus_cdc PURGE")
	if _, err := app.Exec(ctx, `CREATE TABLE caduceus_cdc (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50), amount NUMBER(10,2),
		d DATE, ts TIMESTAMP(6), tz TIMESTAMP WITH TIME ZONE, r RAW(8), f BINARY_DOUBLE, n NVARCHAR2(20), c CLOB)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { app.Exec(context.Background(), "DROP TABLE caduceus_cdc PURGE") })
	if _, err := app.Exec(ctx, "ALTER TABLE caduceus_cdc ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"); err != nil {
		t.Fatal(err)
	}

	open := func(resume cdc.Position) *LogMinerSource {
		t.Helper()
		mc, err := Connect(ctx, mineURL)
		if err != nil {
			t.Fatal(err)
		}
		src, err := NewLogMinerSource(ctx, mc, LogMinerOptions{Tables: []string{schema + ".CADUCEUS_CDC"}, Resume: resume, PollInterval: 200 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { src.Close(context.Background()) })
		return src
	}
	src := open("")

	d := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	ts := time.Date(2026, 3, 4, 5, 6, 7, 123456000, time.UTC)
	tz := time.Date(2026, 3, 4, 5, 6, 7, 0, time.FixedZone("", -7*3600))
	err := app.BeginFunc(ctx, func(tx *Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO caduceus_cdc (id, name, amount, d, ts, tz, r, f, n, c) VALUES (:1, :2, :3, :4, :5, :6, :7, :8, :9, :10)",
			1, "it's", Number("12.50"), d, ts, tz, []byte{0xca, 0xfe}, 1.25, "ünï", "small clob"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "INSERT INTO caduceus_cdc (id, name) VALUES (2, 'two')")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	// Rolled back: never seen.
	tx, _ := app.Begin(ctx)
	tx.Exec(ctx, "INSERT INTO caduceus_cdc (id, name) VALUES (99, 'gone')")
	tx.Rollback(ctx)
	err = app.BeginFunc(ctx, func(tx *Tx) error {
		if _, err := tx.Exec(ctx, "UPDATE caduceus_cdc SET name = NULL, amount = amount + 1 WHERE id = 1"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SAVEPOINT s"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO caduceus_cdc (id, name) VALUES (98, 'undone')"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT s"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "DELETE FROM caduceus_cdc WHERE id = 2")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := app.Exec(ctx, "TRUNCATE TABLE caduceus_cdc"); err != nil {
		t.Fatal(err)
	}

	next := func(s *LogMinerSource) cdc.Change {
		t.Helper()
		ch, err := s.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s %v key=%v before=%v after=%v tx=%s pos=%s %s", ch.Op, ch.Table, ch.Key, ch.Before, ch.After, ch.TxID, ch.Position, ch.Statement)
		return ch
	}
	ins1 := next(src)
	if ins1.Op != cdc.Insert || ins1.Table.Table != "CADUCEUS_CDC" || ins1.Table.Schema != schema || ins1.Position != "" {
		t.Fatalf("first: %+v", ins1)
	}
	a := ins1.After
	want := map[string]any{"ID": int64(1), "NAME": "it's", "AMOUNT": Number("12.5"), "R": []byte{0xca, 0xfe}, "F": 1.25, "N": "ünï", "C": "small clob"}
	for k, v := range want {
		if got := a[k]; !equalValue(got, v) {
			t.Errorf("After[%s] = %#v, want %#v", k, got, v)
		}
	}
	if got, _ := a["D"].(time.Time); !got.Equal(d) {
		t.Errorf("D = %v", a["D"])
	}
	if got, _ := a["TS"].(time.Time); !got.Equal(ts) {
		t.Errorf("TS = %v", a["TS"])
	}
	if got, _ := a["TZ"].(time.Time); !got.Equal(tz) {
		t.Errorf("TZ = %v", a["TZ"])
	}
	if ins1.Key["ID"] != int64(1) || ins1.TxID == "" || ins1.Committed.IsZero() {
		t.Errorf("key %v tx %q committed %v", ins1.Key, ins1.TxID, ins1.Committed)
	}
	ins2 := next(src)
	if ins2.Op != cdc.Insert || ins2.After["ID"] != int64(2) || ins2.Position == "" || ins2.TxID != ins1.TxID {
		t.Fatalf("second: %+v", ins2)
	}
	upd := next(src)
	if upd.Op != cdc.Update || upd.Before["NAME"] != "it's" || upd.After["NAME"] != nil || !equalValue(upd.After["AMOUNT"], Number("13.5")) || upd.Position != "" {
		t.Fatalf("update: %+v", upd)
	}
	del := next(src)
	if del.Op != cdc.Delete || del.Key["ID"] != int64(2) || del.Before["NAME"] != "two" || del.Position == "" {
		t.Fatalf("delete: %+v", del)
	}
	tr := next(src)
	if tr.Op != cdc.Truncate || !strings.Contains(strings.ToUpper(tr.Statement), "TRUNCATE") {
		t.Fatalf("truncate: %+v", tr)
	}
	if _, err := app.Exec(ctx, "ALTER TABLE caduceus_cdc ADD extra NUMBER"); err != nil {
		t.Fatal(err)
	}
	if _, err := app.Exec(ctx, "INSERT INTO caduceus_cdc (id, extra) VALUES (3, 7)"); err != nil {
		t.Fatal(err)
	}
	ddl := next(src)
	if ddl.Op != cdc.DDL || !strings.Contains(strings.ToUpper(ddl.Statement), "ADD EXTRA") {
		t.Fatalf("ddl: %+v", ddl)
	}
	ins3 := next(src)
	if ins3.Op != cdc.Insert || ins3.After["EXTRA"] != int64(7) {
		t.Fatalf("insert after DDL: %+v", ins3)
	}

	// Resuming after the first transaction starts with the second.
	again := open(ins2.Position)
	if ch := next(again); ch.Op != cdc.Update || ch.TxID != upd.TxID {
		t.Fatalf("resumed at %+v", ch)
	}
}

func equalValue(a, b any) bool {
	if x, ok := a.([]byte); ok {
		y, ok := b.([]byte)
		return ok && string(x) == string(y)
	}
	return a == b
}
