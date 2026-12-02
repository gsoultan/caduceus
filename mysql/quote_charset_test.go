// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"encoding/hex"
	"strings"
	"testing"
)

// Under a connection character set whose multibyte characters can end in a
// backslash, GBK, SJIS and Big5 among them, a backslash QuoteLiteral escaped
// was read as the second byte of the character before it, and the escape's
// own backslash then escaped the quote that was meant to close the literal:
// what followed ran as SQL. A literal with any byte outside ASCII is now
// written in hex, with the character set it is in named.
func TestLiveQuoteLiteralUnderAMultibyteCharset(t *testing.T) {
	c := connect(t)
	if _, err := c.Exec(t.Context(), "SET NAMES gbk"); err != nil {
		t.Fatal(err)
	}
	injected := "\xbf\\' , 42 #"
	rows, err := c.Query(t.Context(), "SELECT "+QuoteLiteral(injected))
	if err != nil {
		t.Fatal(err)
	}
	n := len(rows.Columns())
	_ = rows.Close()
	if n != 1 {
		t.Fatalf("the literal ended early: %d columns", n)
	}
	for _, s := range []string{"plain", "it's", `back\slash`, "日本語 and 'quotes'", "\x00\n\r\x1a"} {
		// Results come back in GBK too, so the bytes are compared in hex.
		var got string
		if err := c.QueryRow(t.Context(), "SELECT HEX(CONVERT("+QuoteLiteral(s)+" USING utf8mb4))").Scan(&got); err != nil || got != strings.ToUpper(hex.EncodeToString([]byte(s))) {
			t.Errorf("%q came back as %s, %v", s, got, err)
		}
	}
}
