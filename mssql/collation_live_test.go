// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import "testing"

// Every SQL_ collation's sort order outside a handful used to be read as
// Windows-1252: Czech, Cyrillic or Greek varchar came back as Latin letters,
// without an error, and so did code page 850's. Text in a code page the
// driver reads comes back as it was stored; any other is an error that says
// to cast, never different text.
func TestLiveVarcharInEachCodePage(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	for _, tt := range []struct {
		collation, text string
		readable        bool
	}{
		{"SQL_Latin1_General_CP1_CI_AS", "café €", true},
		{"SQL_Czech_CP1250_CI_AS", "Příliš žluťoučký", false},
		{"SQL_Ukrainian_CP1251_CI_AS", "Привіт", false},
		{"SQL_Latin1_General_CP1253_CI_AS", "Καλημέρα", false},
		{"SQL_Latin1_General_CP850_CI_AS", "Ça va", false},
	} {
		// The column converts the nvarchar on the way in, to its own code
		// page; a CAST would go through the database's first.
		exec(t, c, "CREATE TABLE #cp (v varchar(50) COLLATE "+tt.collation+")")
		exec(t, c, "INSERT INTO #cp VALUES (@p1)", tt.text)
		var got string
		err := c.QueryRow(ctx, "SELECT v FROM #cp").Scan(&got)
		switch {
		case tt.readable && (err != nil || got != tt.text):
			t.Errorf("%s: %q came back as %q, %v", tt.collation, tt.text, got, err)
		case !tt.readable && err == nil:
			t.Errorf("%s: %q was read as %q", tt.collation, tt.text, got)
		}
		if err := c.QueryRow(ctx, "SELECT CAST(v AS nvarchar(50)) FROM #cp").Scan(&got); err != nil || got != tt.text {
			t.Errorf("%s as nvarchar: %q came back as %q, %v", tt.collation, tt.text, got, err)
		}
		exec(t, c, "DROP TABLE #cp")
	}
}
