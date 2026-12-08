// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

func cdcSourceFor(t *testing.T, opts CDCOptions) cdc.Source {
	t.Helper()
	config, err := ParseConfig(liveURL(t))
	if err != nil {
		t.Fatal(err)
	}
	if opts.ServerID == 0 {
		opts.ServerID = 4300
	}
	opts.Include = func(tb cdc.Table) bool { return tb.Table == "" || tb.Table == "cdc_t" }
	src, err := ConnectCDC(t.Context(), config, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = src.Close(context.Background()) })
	return src
}

func nextChange(t *testing.T, src cdc.Source) cdc.Change {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ch, err := src.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

// describe is a change in short, for comparing.
func describe(ch cdc.Change) string {
	s := ch.Op.String() + " " + ch.Table.Table
	if ch.Before != nil {
		s += fmt.Sprintf(" before=%v", ch.Before)
	}
	if ch.After != nil {
		s += fmt.Sprintf(" after=%v", ch.After)
	}
	if ch.Key != nil {
		s += fmt.Sprintf(" key=%v", ch.Key)
	}
	return s
}

func TestLiveCDCSource(t *testing.T) {
	c := connect(t)
	binlogStart(t, c)
	mustExec(t, c, "DROP TABLE IF EXISTS cdc_t")
	mustExec(t, c, "CREATE TABLE cdc_t (id INT UNSIGNED PRIMARY KEY, small TINYINT UNSIGNED, name VARCHAR(20))")
	for _, gtid := range []bool{false, true} {
		t.Run(fmt.Sprintf("gtid=%v", gtid), func(t *testing.T) {
			if gtid && !c.MariaDB() {
				var mode string
				if err := c.QueryRow(t.Context(), "SELECT @@gtid_mode").Scan(&mode); err != nil || mode != "ON" {
					t.Skip("gtid_mode is not ON")
				}
			}
			mustExec(t, c, "DELETE FROM cdc_t")
			src := cdcSourceFor(t, CDCOptions{GTID: gtid})
			mustExec(t, c, "BEGIN")
			mustExec(t, c, "INSERT INTO cdc_t VALUES (1, 200, 'a'), (2, 7, NULL)")
			mustExec(t, c, "COMMIT")
			mustExec(t, c, "UPDATE cdc_t SET name = 'b' WHERE id = 1")
			mustExec(t, c, "DELETE FROM cdc_t WHERE id = 2")
			mustExec(t, c, "TRUNCATE TABLE cdc_t")
			mustExec(t, c, "ALTER TABLE cdc_t COMMENT = 'x'")

			want := []string{
				"INSERT cdc_t after=map[id:1 name:a small:200] key=map[id:1]",
				"INSERT cdc_t after=map[id:2 name:<nil> small:7] key=map[id:2]",
				"UPDATE cdc_t before=map[id:1 name:a small:200] after=map[id:1 name:b small:200] key=map[id:1]",
				"DELETE cdc_t before=map[id:2 name:<nil> small:7] key=map[id:2]",
				"TRUNCATE cdc_t",
				"DDL ",
			}
			var got []cdc.Change
			for range want {
				got = append(got, nextChange(t, src))
			}
			for i, ch := range got {
				if describe(ch) != want[i] {
					t.Errorf("change %d:\n got %s\nwant %s", i, describe(ch), want[i])
				}
			}
			if got[0].Position != "" || got[1].Position == "" {
				t.Errorf("positions %q %q: only the last change of a transaction carries one", got[0].Position, got[1].Position)
			}
			if _, ok := got[0].After["small"].(uint64); !ok {
				t.Errorf("TINYINT UNSIGNED is %T", got[0].After["small"])
			}
			if !strings.Contains(got[5].Statement, "COMMENT") || got[5].Table.Database != c.config.Database {
				t.Errorf("DDL: %+v", got[5])
			}
			if gtid == strings.Contains(string(got[1].Position), ".0") {
				t.Errorf("position %q is not in the form asked for", got[1].Position)
			}

			// Resuming after the insert's transaction starts at the update.
			again := cdcSourceFor(t, CDCOptions{ServerID: 4301, Resume: got[1].Position})
			if ch := nextChange(t, again); describe(ch) != want[2] {
				t.Errorf("resumed at %s: %s", got[1].Position, describe(ch))
			}
		})
	}
}
