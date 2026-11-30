// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"math"
	"testing"
	"time"
)

func TestLenenc(t *testing.T) {
	for _, v := range []uint64{0, 1, 250, 251, 0xffff, 0x10000, 0xffffff, 0x1000000, math.MaxUint64} {
		b := appendLenenc(nil, v)
		got, null, n := readLenenc(b)
		if got != v || null || n != len(b) {
			t.Errorf("%d: got %d %v %d of %d", v, got, null, n, len(b))
		}
		if _, _, n := readLenenc(b[:len(b)-1]); n != 0 && len(b) > 1 {
			t.Errorf("%d: a truncated integer was read", v)
		}
	}
	if _, null, n := readLenenc([]byte{0xfb}); !null || n != 1 {
		t.Error("0xfb is NULL")
	}
	if _, _, _, ok := readLenencString([]byte{5, 'a'}); ok {
		t.Error("a string longer than the packet was read")
	}
}

func TestDateTimeRoundTrip(t *testing.T) {
	for _, tm := range []time.Time{
		time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC),
		time.Date(2024, 2, 29, 23, 59, 58, 0, time.UTC),
		time.Date(1000, 1, 1, 1, 2, 3, 456789000, time.UTC),
		{},
	} {
		b := appendDateTime(nil, tm)
		if int(b[0]) != len(b)-1 {
			t.Fatalf("%v: length byte %d for %d bytes", tm, b[0], len(b)-1)
		}
		got, err := decodeDateTime(b[1:], time.UTC)
		if err != nil || !got.Equal(tm) {
			t.Errorf("%v: got %v %v", tm, got, err)
		}
		text := appendDateTimeText(nil, tm, typeDateTime, 6)
		got, err = parseDateTime(text, time.UTC)
		if err != nil || !got.Equal(tm) {
			t.Errorf("%v: text %q read as %v %v", tm, text, got, err)
		}
	}
}

func TestDurationRoundTrip(t *testing.T) {
	for _, d := range []time.Duration{0, time.Second, -time.Second, 838*time.Hour + 59*time.Minute + 59*time.Second,
		26*time.Hour + 3*time.Minute + 4*time.Second + 5*time.Microsecond, -(time.Hour + time.Microsecond)} {
		b := appendDuration(nil, d)
		got, err := decodeDuration(b[1:])
		if err != nil || got != d {
			t.Errorf("%v: binary read as %v %v", d, got, err)
		}
		text := appendDurationText(nil, d, 6)
		got, err = parseDuration(text)
		if err != nil || got != d {
			t.Errorf("%v: text %q read as %v %v", d, text, got, err)
		}
	}
}

func TestParseInt(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want int64
		ok   bool
	}{
		{"0", 0, true}, {"-1", -1, true}, {"+7", 7, true},
		{"9223372036854775807", math.MaxInt64, true}, {"-9223372036854775808", math.MinInt64, true},
		{"9223372036854775808", 0, false}, {"", 0, false}, {"1.5", 0, false}, {"-", 0, false},
	} {
		got, err := parseInt([]byte(tc.in))
		if (err == nil) != tc.ok || got != tc.want {
			t.Errorf("%q: got %d %v", tc.in, got, err)
		}
	}
	if _, err := parseUint([]byte("18446744073709551616")); err == nil {
		t.Error("2^64 read")
	}
}

func TestQuote(t *testing.T) {
	if got := QuoteIdentifier("a`b"); got != "`a``b`" {
		t.Errorf("identifier: %s", got)
	}
	// A quote is doubled, so the literal cannot end early under either
	// setting of NO_BACKSLASH_ESCAPES.
	if got := QuoteLiteral(`it's \ a`); got != `'it''s \\ a'` {
		t.Errorf("literal: %s", got)
	}
}

func TestStatementCache(t *testing.T) {
	sc := newStatementCache(2)
	a, b, c := &statement{sql: "a"}, &statement{sql: "b"}, &statement{sql: "c"}
	sc.put(a)
	sc.put(b)
	sc.get("a") // b is now the least recently used
	if evicted := sc.put(c); evicted != b {
		t.Fatalf("evicted %v", evicted)
	}
	if sc.get("b") != nil || sc.get("a") != a || sc.get("c") != c {
		t.Fatal("wrong contents")
	}
	sc.remove(a)
	if len(sc.all()) != 1 || len(sc.byText) != 0 {
		t.Fatal("all did not empty the cache")
	}
}

func TestParseHandshake(t *testing.T) {
	// A MySQL 8 handshake: version, connection id, nonce in two parts,
	// capabilities, and caching_sha2_password.
	p := []byte{10}
	p = append(p, "8.4.3\x00"...)
	p = append(p, 7, 0, 0, 0)
	p = append(p, "abcdefgh"...)
	p = append(p, 0)
	caps := clientProtocol41 | clientSecureConnection | clientPluginAuth | clientSSL | clientDeprecateEOF
	p = append(p, byte(caps), byte(caps>>8), 45, 2, 0, byte(caps>>16), byte(caps>>24), 21)
	p = append(p, make([]byte, 10)...)
	p = append(p, "ijklmnopqrst\x00"...)
	p = append(p, "caching_sha2_password\x00"...)
	h, err := parseHandshake(p)
	if err != nil {
		t.Fatal(err)
	}
	if h.version != "8.4.3" || h.connectionID != 7 || string(h.nonce) != "abcdefghijklmnopqrst" || h.caps != caps || h.plugin != pluginCachingSHA2 {
		t.Fatalf("got %+v", h)
	}
	for n := range len(p) {
		_, _ = parseHandshake(p[:n]) // must not panic
	}
}

func FuzzParseHandshake(f *testing.F) {
	f.Add([]byte("\x0a8.0\x00\x01\x00\x00\x00abcdefgh\x00\xff\xff\x2d\x02\x00\xff\xff\x15\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00ijklmnopqrst\x00mysql_native_password\x00"))
	f.Fuzz(func(t *testing.T, p []byte) {
		_, _ = parseHandshake(p)
		_, _ = parseColumn(p)
		_, _ = parseOK(append([]byte{0}, p...))
		_ = parseError(p)
	})
}

// FuzzParseRow feeds rows to both protocols' parsers with a column of every
// type, which must reject what they cannot read rather than panic.
func FuzzParseRow(f *testing.F) {
	f.Add([]byte{0, 0, 1, 2, 3, 4}, false)
	f.Add([]byte{3, 'a', 'b', 'c', 0xfb}, true)
	f.Fuzz(func(t *testing.T, p []byte, text bool) {
		var columns []Column
		for _, typ := range []byte{typeTiny, typeLongLong, typeDouble, typeDateTime, typeTime, typeVarString, typeNewDecimal} {
			columns = append(columns, Column{Type: typ})
		}
		r := &Rows{c: &Conn{location: time.UTC}, columns: columns, binary: !text, values: make([][]byte, len(columns))}
		if !r.parse(p) {
			return
		}
		for i := range columns {
			var v any
			_ = r.scanColumn(i, &v)
			var s string
			_ = r.scanColumn(i, &s)
			_, _ = r.driverValue(i)
		}
	})
}
