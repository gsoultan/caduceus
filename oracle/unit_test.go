// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"bytes"
	"encoding/hex"
	"math"
	"net"
	"strings"
	"testing"
	"time"
)

func TestNumberCodec(t *testing.T) {
	cases := []struct {
		in, hex, out string
	}{
		{"0", "80", "0"},
		{"1", "c102", "1"},
		{"5", "c106", "5"},
		{"-5", "3e6066", "-5"},
		{"100", "c202", "100"},
		{"0.5", "c033", "0.5"},
		{"-0.5", "3f3366", "-0.5"},
		{"12.5", "c10d33", "12.5"},
		{"123.456", "c202182e3d", "123.456"},
		{"-123.456", "3d644e382966", "-123.456"},
		{"1e2", "c202", "100"},
		{"0.0001", "bf02", "0.0001"},
		{"9223372036854775807", "", "9223372036854775807"},
	}
	for _, c := range cases {
		b, err := encodeNumber(c.in)
		if err != nil {
			t.Fatalf("%s: %v", c.in, err)
		}
		want := strings.ReplaceAll(c.hex, " ", "")
		if got := hex.EncodeToString(b); want != "" && got != want {
			t.Errorf("encode %s = %s, want %s", c.in, got, want)
		}
		s, err := decodeNumber(b)
		if err != nil {
			t.Fatal(err)
		}
		if s != c.out {
			t.Errorf("decode(encode(%s)) = %s, want %s", c.in, s, c.out)
		}
	}
	if v := numberValue("9223372036854775807"); v != int64(math.MaxInt64) {
		t.Errorf("numberValue = %#v", v)
	}
	if v := numberValue("9223372036854775808"); v != Number("9223372036854775808") {
		t.Errorf("numberValue = %#v", v)
	}
	if _, err := encodeNumber(strings.Repeat("9", 41)); err == nil {
		t.Error("41 digits encoded")
	}
	for _, bad := range []string{"", "-", "1.2.3", "abc", "1e"} {
		if _, err := encodeNumber(bad); err == nil {
			t.Errorf("%q encoded", bad)
		}
	}
}

func TestBinaryDouble(t *testing.T) {
	for _, f := range []float64{0, 1, -1, 1.5, -2.25, math.MaxFloat64, math.SmallestNonzeroFloat64, math.Inf(1), math.Inf(-1)} {
		got, err := decodeBinaryDouble(encodeBinaryDouble(f))
		if err != nil || got != f {
			t.Errorf("%v: %v %v", f, got, err)
		}
	}
}

func TestTimeCodec(t *testing.T) {
	in := time.Date(2026, 12, 4, 13, 14, 15, 123456789, time.FixedZone("", -(3*3600+30*60)))
	for _, local := range []bool{false, true} {
		got, err := decodeTime(encodeTimestampTZ(in, local))
		if err != nil {
			t.Fatal(err)
		}
		if !got.Equal(in) {
			t.Errorf("local %v: %v, want %v", local, got, in)
		}
		if _, off := got.Zone(); off != -(3*3600 + 30*60) {
			t.Errorf("offset %d", off)
		}
	}
	d, err := decodeTime([]byte{120, 126, 12, 4, 14, 15, 16})
	if err != nil || !d.Equal(time.Date(2026, 12, 4, 13, 14, 15, 0, time.UTC)) {
		t.Errorf("date %v %v", d, err)
	}
}

func TestStrings(t *testing.T) {
	for _, cs := range []int{csAL32UTF8, csAL16UTF16} {
		b, err := encodeString("héllo ✓ 日本 😀", cs)
		if err != nil {
			t.Fatal(err)
		}
		s, err := decodeString(b, cs)
		if err != nil || s != "héllo ✓ 日本 😀" {
			t.Errorf("charset %d: %q %v", cs, s, err)
		}
	}
	b, _ := encodeString("€ café", csWE8MSWIN1252)
	if !bytes.Equal(b, []byte{0x80, ' ', 'c', 'a', 'f', 0xe9}) {
		t.Errorf("1252: % x", b)
	}
	if s, _ := decodeString(b, csWE8MSWIN1252); s != "€ café" {
		t.Errorf("1252: %q", s)
	}
	if s, _ := unistr(`\00FC\65E5\D83D\DE00x\\`); s != "ü日😀x\\" {
		t.Errorf("unistr %q", s)
	}
}

func TestStatementKind(t *testing.T) {
	for sql, want := range map[string]kind{
		"SELECT 1 FROM DUAL":                 kindQuery,
		"  with x as (select 1) select":      kindQuery,
		"/* hint */ select 1":                kindQuery,
		"-- c\nSELECT 1":                     kindQuery,
		"(select 1 from dual)":               kindQuery,
		"insert into t values (1)":           kindDML,
		"MERGE INTO t":                       kindDML,
		"begin null; end;":                   kindPLSQL,
		"DECLARE x number; BEGIN NULL; END;": kindPLSQL,
		"CREATE TABLE t (x number)":          kindOther,
		"":                                   kindOther,
	} {
		if got := statementKind(sql); got != want {
			t.Errorf("%q: %v, want %v", sql, got, want)
		}
	}
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("oracle://u:p%40ss@db.example.com:1522/ORCLPDB1?role=sysdba&tls=true&connect_timeout=5&prefetch_rows=100")
	if err != nil {
		t.Fatal(err)
	}
	if c.Host != "db.example.com" || c.Port != 1522 || c.User != "u" || c.Password != "p@ss" || c.Service != "ORCLPDB1" ||
		c.Role != RoleSysDBA || c.TLS == nil || c.TLS.ServerName != "db.example.com" || c.DialTimeout != 5*time.Second || c.PrefetchRows != 100 {
		t.Errorf("%+v", c)
	}
	c, err = ParseConfig("oracle://u:p@h?sid=XE")
	if err != nil || c.SID != "XE" || c.Service != "" {
		t.Errorf("%+v %v", c, err)
	}
	for _, bad := range []string{"postgres://h/x", "oracle://h", "oracle://h/x?nope=1", "oracle://h:0/x", "oracle://h/x?role=king", "oracle://h/x?tls=maybe"} {
		if _, err := ParseConfig(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
	d := (&Config{Service: "S", TLS: c.TLS}).descriptor("h", 1521, "p")
	if !strings.Contains(d, "(PROTOCOL=TCP)(HOST=h)(PORT=1521)") || !strings.Contains(d, "(SERVICE_NAME=S)") {
		t.Errorf("descriptor %s", d)
	}
	if h, p := parseAddress("(ADDRESS=(PROTOCOL=tcp)(HOST=10.0.0.5)(PORT=1530))"); h != "10.0.0.5" || p != 1530 {
		t.Errorf("redirect %s %d", h, p)
	}
}

func TestParseRedo(t *testing.T) {
	st, err := parseRedo(`insert into "APP"."T"("ID","NAME","D","R","N","C") values ('1','it''s',TO_DATE('2026-12-04 07:56:20', 'YYYY-MM-DD HH24:MI:SS'),HEXTORAW('0a0b'),UNISTR('\00FC'),EMPTY_CLOB())`)
	if err != nil {
		t.Fatal(err)
	}
	if st.op != 'I' || st.schema != "APP" || st.table != "T" || len(st.set) != 6 {
		t.Fatalf("%+v", st)
	}
	if st.set[1].val.text != "it's" || st.set[2].val.fn != "TO_DATE" || st.set[2].val.args[1] != "YYYY-MM-DD HH24:MI:SS" || st.set[5].val.fn != "EMPTY_CLOB" {
		t.Errorf("%+v", st.set)
	}
	st, err = parseRedo(`update "APP"."T" set "NAME" = NULL, "F" = '2.5E+000' where "ID" = '1' and "NAME" = 'a
b' and "D" IS NULL`)
	if err != nil {
		t.Fatal(err)
	}
	if st.op != 'U' || len(st.set) != 2 || !st.set[0].val.null || len(st.where) != 3 || st.where[1].val.text != "a\nb" || !st.where[2].val.null {
		t.Errorf("%+v", st)
	}
	st, err = parseRedo(`delete from "APP"."T" where ROWID = 'AAASA+AAYAAAABEAAC'`)
	if err != nil || st.op != 'D' || len(st.where) != 0 {
		t.Errorf("%+v %v", st, err)
	}
	st, err = parseRedo(`delete from "APP"."T" where "COL 1" = HEXTORAW('c102') and "COL 2" IS NULL`)
	if err != nil || len(st.where) != 2 || st.where[0].col != "COL 1" || st.where[0].val.fn != "HEXTORAW" {
		t.Errorf("%+v %v", st, err)
	}
	for _, bad := range []string{"", "select 1", `insert into "A"."T"("X") values (`, `update "A"."T" set "X" = `, `delete from "A"."T" where "X" ~ 1`} {
		if _, err := parseRedo(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestConvertRedo(t *testing.T) {
	num := &columnMeta{dataType: "NUMBER"}
	if v, _ := convertRedo(num, redoValue{text: "12.50"}, csAL32UTF8, csAL16UTF16); v != Number("12.5") {
		t.Errorf("number %#v", v)
	}
	if v, _ := convertRedo(num, redoValue{fn: "HEXTORAW", args: []string{"c102"}}, csAL32UTF8, csAL16UTF16); v != int64(1) {
		t.Errorf("stored number %#v", v)
	}
	nv := &columnMeta{dataType: "NVARCHAR2", charsetNC: true}
	if v, _ := convertRedo(nv, redoValue{fn: "HEXTORAW", args: []string{"00fc65e5672c"}}, csAL32UTF8, csAL16UTF16); v != "ü日本" {
		t.Errorf("nvarchar %#v", v)
	}
	tz := &columnMeta{dataType: "TIMESTAMP(6) WITH TIME ZONE"}
	v, err := convertRedo(tz, redoValue{fn: "TO_TIMESTAMP_TZ", args: []string{"2026-12-04 07:56:20.825044000 -07:00"}}, csAL32UTF8, csAL16UTF16)
	if tt, _ := v.(time.Time); err != nil || !tt.Equal(time.Date(2026, 12, 4, 14, 56, 20, 825044000, time.UTC)) {
		t.Errorf("tstz %v %v", v, err)
	}
	ds := &columnMeta{dataType: "INTERVAL DAY(2) TO SECOND(6)"}
	if v, _ := convertRedo(ds, redoValue{fn: "TO_DSINTERVAL", args: []string{"+000000003 04:05:06.500000000"}}, 0, 0); v != 3*24*time.Hour+4*time.Hour+5*time.Minute+6500*time.Millisecond {
		t.Errorf("ds %v", v)
	}
	if _, err := convertRedo(&columnMeta{dataType: "CLOB"}, redoValue{fn: "EMPTY_CLOB"}, 0, 0); err != errSkip {
		t.Errorf("empty clob %v", err)
	}
	if v, _ := convertRedo(nil, redoValue{null: true}, 0, 0); v != nil {
		t.Errorf("null %v", v)
	}
}

func FuzzParseConfig(f *testing.F) {
	f.Add("oracle://u:p@h:1521/S?role=sysdba&tls=insecure")
	f.Add("oracle://h/x?sid=XE&connect_timeout=1s")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err == nil && c.Service == "" && c.SID == "" {
			t.Fatal("no service or sid")
		}
	})
}

func FuzzParseRedo(f *testing.F) {
	f.Add(`insert into "A"."T"("X","Y") values ('1',TO_DATE('2026-01-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS'))`)
	f.Add(`update "A"."T" set "X" = NULL where "Y" = HEXTORAW('00') and "Z" IS NULL`)
	f.Add(`delete from "A"."T" where ROWID = 'AAA'`)
	f.Fuzz(func(t *testing.T, s string) {
		st, err := parseRedo(s)
		if err == nil && st.op == 0 {
			t.Fatal("no operation")
		}
	})
}

func FuzzNumber(f *testing.F) {
	f.Add([]byte{0xc1, 0x02})
	f.Add([]byte{0x3e, 0x60, 0x66})
	f.Add([]byte{0x80})
	f.Fuzz(func(t *testing.T, b []byte) {
		s, err := decodeNumber(b)
		if err != nil {
			return
		}
		e, err := encodeNumber(s)
		if err != nil {
			t.Fatalf("%x decodes to %s, which does not encode: %v", b, s, err)
		}
		s2, err := decodeNumber(e)
		if err != nil || s2 != s {
			t.Fatalf("%x: %s then %s (%v)", b, s, s2, err)
		}
	})
}

// discardConn is a connection whose writes go nowhere.
type discardConn struct{ net.Conn }

func (discardConn) Write(b []byte) (int, error) { return len(b), nil }

// FuzzReadReply feeds a statement's reply reader arbitrary bytes: it must
// return, with a value or an error, and never panic.
func FuzzReadReply(f *testing.F) {
	f.Add([]byte{4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{16, 0, 1, 1, 1, 1, 1, 2, 0, 0, 1, 22, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 1, 'X', 0, 0, 0, 0, 0, 7, 2, 0xc1, 2, 9})
	f.Fuzz(func(t *testing.T, b []byte) {
		tr := newTransport(discardConn{})
		tr.br.Reset(bytes.NewReader(nil))
		tr.in = b
		tr.ttcVersion = 11
		c := &Conn{t: tr, nego: &negotiation{charset: csAL32UTF8, ncharset: csAL16UTF16}}
		cur := &cursor{c: c, binds: make([]bind, 2)}
		_ = c.readReply(cur.handle)
		for _, row := range cur.rows {
			_ = row
		}
	})
}
