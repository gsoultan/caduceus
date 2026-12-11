// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/internal/cell"
)

// FuzzDecodeCell checks that decoding a value into a cell agrees with
// convertJSON, which Values and Scan gave before cells: the same value, or
// an error for the same tokens. It checks Scan's fast path against Assign
// too, for each destination it takes.
func FuzzDecodeCell(f *testing.F) {
	for _, s := range []string{
		"bigint|123", "bigint|-0", "bigint|1.5", "bigint|99999999999999999999", "integer|\"1\"",
		"double|\"NaN\"", "double|\"-Infinity\"", "double|1e400", "real|-0", "double|\"x\"",
		"varchar|\"a\\u00e9\"", "varchar|\"\\ud800\"", "varchar|12", "varchar|true", "varchar|null", "char(3)|\"abc\"",
		"decimal(10,2)|\"1.50\"", "decimal(10,2)|1.5", "decimal(3,0)|true",
		"boolean|true", "boolean|false", "boolean|1",
		"varbinary|\"aGVsbG8=\"", "varbinary|\"\"", "varbinary|\"!!\"",
		"date|\"2026-01-02\"", "date|\"2026-02-30\"",
		"timestamp(3)|\"2026-01-02 03:04:05.123\"", "timestamp(12)|\"2026-01-02 03:04:05.123456789012\"",
		"timestamp(3) with time zone|\"2026-01-02 03:04:05.123 UTC\"",
		"timestamp(3) with time zone|\"2026-01-02 03:04:05.123 +08:00\"",
		"timestamp(3) with time zone|\"2026-01-02 03:04:05.123 America/Los_Angeles\"",
		"timestamp(3) with time zone|\"2026-01-02 03:04:05.123 Nowhere/Else\"",
		"array(integer)|[1,null]", "row(a bigint)|[1]", "map(varchar,bigint)|{\"a\":1}", "json|\"{}\"", "uuid|\"x\"",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		typ, tok, ok := bytes.Cut([]byte(s), []byte("|"))
		if !ok || len(tok) == 0 || !json.Valid(tok) {
			return
		}
		ty, err := ParseType(string(typ))
		if err != nil {
			return
		}
		tok = bytes.TrimSpace(tok)
		want, wantErr := ty.convertJSON(tok)
		var d decoder
		var c cell.Cell
		err = d.decode(&c, ty, codeOf(ty), tok)
		if (err != nil) != (wantErr != nil) {
			t.Fatalf("%s %s: decode error %v, convertJSON error %v", typ, tok, err, wantErr)
		}
		if err != nil {
			if err.Error() != wantErr.Error() {
				t.Fatalf("%s %s: decode error %q, convertJSON error %q", typ, tok, err, wantErr)
			}
			return
		}
		if got := c.Value(); fmt.Sprintf("%#v", got) != fmt.Sprintf("%#v", want) {
			t.Fatalf("%s %s: decode %#v, convertJSON %#v", typ, tok, got, want)
		}
		checkScan(t, &c, want)
	})
}

// checkScan checks that what Cell.Scan takes, it sets as Assign does.
func checkScan(t *testing.T, c *cell.Cell, v any) {
	t.Helper()
	for _, dest := range []any{
		new(int64), new(int), new(int32), new(float64), new(bool), new(string), new([]byte),
		new(time.Time), new(sql.NullInt64), new(sql.NullFloat64), new(sql.NullBool),
		new(sql.NullString), new(sql.NullTime),
	} {
		if !c.Scan(dest) {
			continue
		}
		want := reflect.New(reflect.TypeOf(dest).Elem()).Interface()
		if err := Assign(want, v); err != nil {
			t.Fatalf("%#v: Scan took %T, which Assign refuses: %v", v, dest, err)
		}
		got, want := reflect.ValueOf(dest).Elem().Interface(), reflect.ValueOf(want).Elem().Interface()
		if fmt.Sprintf("%#v", got) != fmt.Sprintf("%#v", want) {
			t.Fatalf("%#v: Scan into %T set %#v, Assign %#v", v, dest, got, want)
		}
	}
}

func TestScanRawBytes(t *testing.T) {
	page := `{"id":"q","columns":[{"name":"s","type":"varchar"},{"name":"b","type":"varbinary"}],"data":[["abc","aGk="],[null,""],["",null]],"stats":{"state":"FINISHED"}}`
	rows := pageRows(t, page)
	var s, b sql.RawBytes
	want := [][2]string{{"abc", "hi"}, {"<nil>", ""}, {"", "<nil>"}}
	for i := 0; rows.Next(); i++ {
		if err := rows.Scan(&s, &b); err != nil {
			t.Fatal(err)
		}
		show := func(r sql.RawBytes) string {
			if r == nil {
				return "<nil>"
			}
			return string(r)
		}
		if got := [2]string{show(s), show(b)}; got != want[i] {
			t.Fatalf("row %d: %q, want %q", i, got, want[i])
		}
	}
}

// TestValuesAfterScan checks that Values, called partway through, and
// Scan agree, and that the slice Values gave is filled by each Next after.
func TestValuesAfterScan(t *testing.T) {
	page := `{"id":"q","columns":[{"name":"n","type":"bigint"},{"name":"s","type":"varchar"}],"data":[[1,"a"],[2,"b"],[3,"c"]],"stats":{"state":"FINISHED"}}`
	rows := pageRows(t, page)
	var n int64
	var s string
	rows.Next()
	if err := rows.Scan(&n, &s); err != nil || n != 1 || s != "a" {
		t.Fatal(n, s, err)
	}
	vals := rows.Values()
	if vals[0] != int64(1) || vals[1] != "a" {
		t.Fatalf("Values = %#v", vals)
	}
	rows.Next()
	if vals[0] != int64(2) || vals[1] != "b" {
		t.Fatalf("after Next, the slice Values gave holds %#v", vals)
	}
	var anyN any
	if err := rows.Scan(&anyN, &s); err != nil || anyN != int64(2) || s != "b" {
		t.Fatal(anyN, s, err)
	}
}

func pageRows(t testing.TB, page string) *Rows {
	t.Helper()
	var resp response
	dec := json.NewDecoder(bytes.NewReader([]byte(page)))
	dec.UseNumber()
	if err := dec.Decode(&resp); err != nil {
		t.Fatal(err)
	}
	r := &Rows{}
	r.page(&resp)
	return r
}

// TestScanAllocs checks that scanning a row of the scalar types into
// destinations of their own types allocates nothing but the string.
func TestScanAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector allocates")
	}
	var page bytes.Buffer
	page.WriteString(`{"id":"q","columns":[{"name":"n","type":"bigint"},{"name":"s","type":"varchar"},{"name":"f","type":"double"},{"name":"t","type":"timestamp(3)"},{"name":"z","type":"timestamp(3) with time zone"},{"name":"b","type":"boolean"},{"name":"d","type":"date"}],"data":[`)
	const n = 1000
	for i := range n {
		if i > 0 {
			page.WriteByte(',')
		}
		page.WriteString(`[123456,"a \"quoted\" string",1.5,"2026-01-02 03:04:05.123","2026-01-02 03:04:05.123 Europe/Paris",true,"2026-01-02"]`)
	}
	page.WriteString(`],"stats":{"state":"FINISHED"}}`)
	rows := pageRows(t, page.String())
	var (
		num   int64
		s     sql.RawBytes
		f     float64
		at    time.Time
		zoned time.Time
		b     bool
		day   sql.NullTime
	)
	allocs := testing.AllocsPerRun(n-1, func() {
		if !rows.Next() {
			t.Fatal("no row", rows.Err())
		}
		if err := rows.Scan(&num, &s, &f, &at, &zoned, &b, &day); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("Next and Scan allocated %v times a row", allocs)
	}
	if string(s) != `a "quoted" string` || zoned.Location().String() != "Europe/Paris" || !day.Valid {
		t.Fatalf("scanned %q %v %v", s, zoned, day)
	}
}

// FuzzFastTimestamp checks that what fastTimestamp parses, parseTimestamp
// and time.Parse parse the same.
func FuzzFastTimestamp(f *testing.F) {
	for _, s := range []string{"2026-01-02", "2024-02-29", "2023-02-29", "2026-01-02 03:04:05", "2026-01-02 03:04:05.1", "2026-01-02 03:04:05.123456789012", "2026-12-31 23:59:59.999", "2026-01-02 24:00:00", "2026-01-02 3:04:05", "2026-01-02 03:04:05.", "0000-01-01 00:00:00"} {
		f.Add(s)
	}
	paris, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		f.Skip(err)
	}
	f.Fuzz(func(t *testing.T, s string) {
		for _, loc := range []*time.Location{time.UTC, paris} {
			got, ok := fastTimestamp([]byte(s), loc)
			if !ok {
				continue
			}
			var want time.Time
			var err error
			if len(s) == 10 {
				want, err = time.ParseInLocation("2006-01-02", s, loc)
			} else {
				want, err = parseTimestamp(s, loc)
			}
			if err != nil || !got.Equal(want) || got.Location() != want.Location() {
				t.Fatalf("%q in %s: fastTimestamp %v, time.Parse %v, %v", s, loc, got, want, err)
			}
		}
	})
}
