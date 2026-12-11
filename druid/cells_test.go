// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package druid

import (
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/internal/cell"
)

// FuzzDecodeCell checks that decoding a value into a cell agrees with
// rawValue, which Values and Scan gave before cells, and that Scan's fast
// path sets what assign does.
func FuzzDecodeCell(f *testing.F) {
	for _, s := range []string{
		"TIMESTAMP|\"2026-01-02T03:04:05.123Z\"", "TIMESTAMP|1767322800000", "DATE|\"2026-01-02T03:04:05+08:00\"", "TIMESTAMP|\"x\"", "TIMESTAMP|1.5",
		"BIGINT|7", "BIGINT|-0", "BIGINT|1e3", "BIGINT|\"7\"", "BIGINT|true",
		"DOUBLE|1.5", "DOUBLE|\"NaN\"", "FLOAT|\"-Infinity\"", "DECIMAL|1", "DOUBLE|\"1\"",
		"BOOLEAN|true", "BOOLEAN|0", "BOOLEAN|1", "BOOLEAN|0.0", "BOOLEAN|\"true\"",
		"VARCHAR|\"a\\\"b\\u00e9\"", "VARCHAR|\"\\ud800\"", "VARCHAR|12", "VARCHAR|true", "CHAR|null",
		"ARRAY|[1,2]", "OTHER|{\"k\":1}", "OTHER|1", "OTHER|\"s\"",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		sqlType, tok, ok := strings.Cut(s, "|")
		tok = strings.TrimSpace(tok)
		if !ok || tok == "" {
			return
		}
		if _, err := splitRow([]byte("["+tok+"]"), nil); err != nil {
			return
		}
		col := Column{Name: "c", Type: "LONG", SQLType: sqlType}
		if sqlType == "ARRAY" {
			col.Type = "ARRAY<LONG>"
		}
		want, wantErr := rawValue(col, []byte(tok))
		var c cell.Cell
		var scratch []byte
		err := decodeCell(&c, col, codeOf(col), []byte(tok), &scratch)
		if (err != nil) != (wantErr != nil) {
			t.Fatalf("%s %s: decodeCell error %v, rawValue error %v", sqlType, tok, err, wantErr)
		}
		if err != nil {
			if err.Error() != wantErr.Error() {
				t.Fatalf("%s %s: decodeCell error %q, rawValue error %q", sqlType, tok, err, wantErr)
			}
			return
		}
		if got := c.Value(); fmt.Sprintf("%#v", got) != fmt.Sprintf("%#v", want) {
			t.Fatalf("%s %s: decodeCell %#v, rawValue %#v", sqlType, tok, got, want)
		}
		for _, dest := range []any{
			new(int64), new(int), new(int32), new(float64), new(bool), new(string),
			new(time.Time), new(sql.NullInt64), new(sql.NullFloat64), new(sql.NullBool),
			new(sql.NullString), new(sql.NullTime),
		} {
			if !c.Scan(dest) {
				continue
			}
			ref := reflect.New(reflect.TypeOf(dest).Elem()).Interface()
			if err := assign(ref, want); err != nil {
				t.Fatalf("%#v: Scan took %T, which assign refuses: %v", want, dest, err)
			}
			got, exp := reflect.ValueOf(dest).Elem().Interface(), reflect.ValueOf(ref).Elem().Interface()
			if fmt.Sprintf("%#v", got) != fmt.Sprintf("%#v", exp) {
				t.Fatalf("%#v: Scan into %T set %#v, assign %#v", want, dest, got, exp)
			}
		}
	})
}

func serveRows(t testing.TB, body string) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	c, err := NewClient(Config{URL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

const cellHeader = `["__time","n","s","f","b"]` + "\n" + `["LONG","LONG","STRING","DOUBLE","LONG"]` + "\n" + `["TIMESTAMP","BIGINT","VARCHAR","DOUBLE","BOOLEAN"]` + "\n"

// TestValuesAfterEnd checks that Values and Scan still give the last row
// once Next has reached the end, as they did when Next boxed every row,
// though the reader's buffer has moved on.
func TestValuesAfterEnd(t *testing.T) {
	c := serveRows(t, cellHeader+`[1767322800000,1,"one",1.5,1]`+"\n"+`[1767322800000,2,"two",2.5,0]`+"\n\n")
	rows, err := c.Query(t.Context(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	var n int64
	var s string
	var f float64
	var at time.Time
	var b bool
	if err := rows.Scan(&at, &n, &s, &f, &b); err != nil || n != 2 || s != "two" || f != 2.5 || b {
		t.Fatal(n, s, f, b, err)
	}
	if v := rows.Values(); v[2] != "two" {
		t.Fatalf("Values = %#v", v)
	}
}

// TestScanAllocs checks that reading and scanning a row of the scalar types
// into destinations of their own types allocates nothing.
func TestScanAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector allocates")
	}
	const n = 1000
	var body strings.Builder
	body.WriteString(cellHeader)
	for range n {
		body.WriteString(`["2026-01-02T03:04:05.000Z",123456,"a \"quoted\" string",1.5,1]` + "\n")
	}
	body.WriteString("\n")
	c := serveRows(t, body.String())
	rows, err := c.Query(t.Context(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var (
		at  time.Time
		num int64
		s   sql.RawBytes
		f   float64
		b   sql.NullBool
	)
	allocs := testing.AllocsPerRun(n-1, func() {
		if !rows.Next() {
			t.Fatal("no row", rows.Err())
		}
		if err := rows.Scan(&at, &num, &s, &f, &b); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("Next and Scan allocated %v times a row", allocs)
	}
	if string(s) != `a "quoted" string` || num != 123456 || !b.Bool {
		t.Fatalf("scanned %q %d %v", s, num, b)
	}
}
