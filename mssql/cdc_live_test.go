// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// CDCSource reads inserts, updates with their old values, deletes and DDL
// in commit order across two tables, gives each transaction's last change
// the Position, and a source resumed from one reads only what came after.
func TestLiveCDCSource(t *testing.T) {
	master := connect(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	exec(t, master, "IF DB_ID('caduceus_cdc') IS NULL CREATE DATABASE caduceus_cdc")
	url := os.Getenv("MSSQL_URL")
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	url += sep + "database=caduceus_cdc"
	db, err := Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	exec(t, db, `IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()) = 0 EXEC sys.sp_cdc_enable_db`)
	for _, table := range []string{"cdc_a", "cdc_b"} {
		exec(t, db, "IF OBJECT_ID('dbo."+table+"') IS NOT NULL BEGIN IF EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = 'dbo_"+table+"') EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'"+table+"', @capture_instance = N'dbo_"+table+"'; DROP TABLE dbo."+table+" END")
		exec(t, db, "CREATE TABLE dbo."+table+" (id int PRIMARY KEY, note nvarchar(20), amount decimal(9,2))")
		exec(t, db, "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'"+table+"', @role_name = NULL, @supports_net_changes = 0")
	}
	// Without SQL Server Agent the test runs the capture itself; with it,
	// the scan is refused (error 22903) and the capture job does the work.
	scan := func() {
		t.Helper()
		if _, err := db.Exec(ctx, "EXEC sys.sp_cdc_scan @maxtrans = 500, @maxscans = 10, @continuous = 0"); err != nil && !strings.Contains(err.Error(), "22903") {
			t.Fatal(err)
		}
	}
	scan()
	sourceConn, err := Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	src, err := NewCDCSource(ctx, sourceConn, CDCOptions{CaptureInstances: []string{"dbo_cdc_a", "dbo_cdc_b"}, PollInterval: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	exec(t, db, "BEGIN TRAN; INSERT INTO dbo.cdc_a VALUES (1, N'a', 1.50); INSERT INTO dbo.cdc_b VALUES (7, N'b', 2.25); COMMIT")
	exec(t, db, "UPDATE dbo.cdc_a SET note = N'c' WHERE id = 1")
	exec(t, db, "DELETE FROM dbo.cdc_b WHERE id = 7")
	scan()
	want := []struct {
		op       cdc.Op
		table    string
		position bool
	}{{cdc.Insert, "cdc_a", false}, {cdc.Insert, "cdc_b", true}, {cdc.Update, "cdc_a", true}, {cdc.Delete, "cdc_b", true}}
	var got []cdc.Change
	for i, w := range want {
		ch, err := src.Next(ctx)
		if err != nil {
			t.Fatalf("change %d: %v", i, err)
		}
		if ch.Op != w.op || ch.Table.Table != w.table || ch.Table.Schema != "dbo" || ch.Table.Database != "caduceus_cdc" || (ch.Position != "") != w.position {
			t.Fatalf("change %d = %+v", i, ch)
		}
		got = append(got, ch)
	}
	if got[0].After["note"] != "a" || got[0].Key["id"] != int64(1) || got[0].TxID != got[1].TxID {
		t.Errorf("insert %+v", got[0])
	}
	if got[2].Before["note"] != "a" || got[2].After["note"] != "c" {
		t.Errorf("update before %v after %v", got[2].Before, got[2].After)
	}
	if got[3].Before["id"] != int64(7) || got[3].Key["id"] != int64(7) {
		t.Errorf("delete %+v", got[3])
	}
	if err := src.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Next(ctx); err != cdc.ErrClosed {
		t.Fatalf("Next after Close: %v", err)
	}

	sourceConn, err = Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	again, err := NewCDCSource(ctx, sourceConn, CDCOptions{Resume: got[1].Position, PollInterval: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close(ctx)
	exec(t, db, "ALTER TABLE dbo.cdc_a ADD extra int NULL")
	scan()
	for i, w := range []cdc.Op{cdc.Update, cdc.Delete, cdc.DDL} {
		ch, err := again.Next(ctx)
		if err != nil {
			t.Fatalf("resumed change %d: %v", i, err)
		}
		if ch.Op != w || (i < 2 && ch.Position != got[i+2].Position) {
			t.Fatalf("resumed change %d = %+v", i, ch)
		}
		if w == cdc.DDL && !strings.Contains(ch.Statement, "extra") {
			t.Errorf("DDL %q", ch.Statement)
		}
	}
}
