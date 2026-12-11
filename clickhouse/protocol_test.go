// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/big"
	"net"
	"net/netip"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// replyConn serves one reply and then EOF, and swallows what is written.
type replyConn struct {
	net.Conn
	r io.Reader
}

func (c *replyConn) Read(b []byte) (int, error)       { return c.r.Read(b) }
func (c *replyConn) Write(b []byte) (int, error)      { return len(b), nil }
func (c *replyConn) Close() error                     { return nil }
func (c *replyConn) SetDeadline(time.Time) error      { return nil }
func (c *replyConn) SetReadDeadline(time.Time) error  { return nil }
func (c *replyConn) SetWriteDeadline(time.Time) error { return nil }

// fakeConn is a connection that reads reply. Its buffer starts small, so
// that blocks straddle refills.
func fakeConn(reply []byte) *Conn {
	return &Conn{
		netConn:  &replyConn{r: bytes.NewReader(reply)},
		config:   &Config{},
		buf:      make([]byte, 64),
		pin:      -1,
		revision: clientRevision,
		location: time.UTC,
		maxBlock: 1 << 20,
		open:     true,
	}
}

// sampleColumn is a column of the sample block: its type and values.
type sampleColumn struct {
	typ    string
	values []any
}

var sampleColumns = []sampleColumn{
	{"Int64", []any{int64(-1), int64(1 << 40)}},
	{"UInt8", []any{uint8(0), uint8(255)}},
	{"String", []any{"", "héllo\tworld"}},
	{"Nullable(Float64)", []any{nil, 2.5}},
	{"LowCardinality(String)", []any{"a", "a"}},
	{"LowCardinality(Nullable(String))", []any{nil, "b"}},
	{"Array(String)", []any{[]string{}, []string{"x", "y"}}},
	{"Array(Nullable(Int32))", []any{[]*int32{nil}, []*int32{ptr(int32(7))}}},
	{"Map(String, UInt8)", []any{map[string]uint8{}, map[string]uint8{"k": 9}}},
	{"DateTime64(3, 'UTC')", []any{time.Date(1969, 12, 31, 23, 59, 59, 500e6, time.UTC), time.Date(2026, 1, 2, 3, 4, 5, 6e6, time.UTC)}},
	{"DateTime('UTC')", []any{time.Unix(0, 0).UTC(), time.Unix(1<<31, 0).UTC()}},
	{"Date", []any{time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2149, 6, 6, 0, 0, 0, 0, time.UTC)}},
	{"Date32", []any{time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2299, 12, 31, 0, 0, 0, 0, time.UTC)}},
	{"Decimal(10, 2)", []any{"-0.05", "12345678.90"}},
	{"Decimal(40, 3)", []any{"-1.000", "123456789012345678901234567890123.456"}},
	{"Int128", []any{big.NewInt(-5), new(big.Int).Lsh(big.NewInt(1), 100)}},
	{"UInt256", []any{big.NewInt(0), new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))}},
	{"UUID", []any{"00000000-0000-0000-0000-000000000000", "2b41376c-d482-4b1f-b8f2-89098583cbcb"}},
	{"IPv4", []any{netip.MustParseAddr("1.2.3.4"), netip.MustParseAddr("255.0.0.1")}},
	{"IPv6", []any{netip.MustParseAddr("::1"), netip.MustParseAddr("2001:db8::ff")}},
	{"FixedString(3)", []any{"ab\x00", "xyz"}},
	{"Enum8('a' = 1, 'b,c' = -2)", []any{"a", "b,c"}},
	{"Bool", []any{true, false}},
	{"Float32", []any{float32(1.5), float32(math.Copysign(0, -1))}},
	{"Tuple(String, Int32)", []any{[]any{"t", int32(1)}, []any{"u", int32(-1)}}},
	{"Tuple(a String, b Array(UInt16))", []any{[]any{"t", []uint16{1, 2}}, []any{"", []uint16{}}}},
	{"Nullable(Nothing)", []any{nil, nil}},
	{"Point", []any{[]any{1.5, -2.5}, []any{0.0, 0.0}}},
	{"Variant(Array(Int64), String, UInt64)", []any{"s", []int64{3}}},
}

func ptr[T any](v T) *T { return &v }

// appendSampleBlock appends a Data packet of the sample columns, encoded by
// the batch encoders, which the test then decodes: a round trip.
func appendSampleBlock(t testing.TB, b []byte, c *Conn) []byte {
	encoders := make([]encoder, len(sampleColumns))
	for i, col := range sampleColumns {
		typ, err := parseType(col.typ)
		if err != nil {
			t.Fatal(err)
		}
		if encoders[i], err = newEncoder(c, typ); err != nil {
			t.Fatal(col.typ, err)
		}
		for _, v := range col.values {
			if err := encoders[i].append(v); err != nil {
				t.Fatalf("%s %v: %v", col.typ, v, err)
			}
		}
	}
	b = appendUvarint(b, serverData)
	b = appendString(b, "")
	b = appendBlockInfo(b)
	b = appendUvarint(b, uint64(len(sampleColumns)))
	b = appendUvarint(b, 2)
	for i, col := range sampleColumns {
		b = appendString(b, "c"+strconv.Itoa(i))
		b = appendString(b, col.typ)
		b = append(b, 0)
		b = encoders[i].data(encoders[i].prefix(b))
	}
	return b
}

// sampleReply is a result: its header, the sample block, profile events,
// progress, the empty block that ends it, and EndOfStream.
func sampleReply(t testing.TB) []byte { return sampleReplyOf(t, false) }

// sampleReplyOf is sampleReply, its blocks of data compressed if compress.
func sampleReplyOf(t testing.TB, compress bool) []byte {
	c := fakeConn(nil)
	squeeze := func(b []byte, from int) []byte {
		if compress {
			return c.compressFrom(b, from)
		}
		return b
	}
	var b []byte
	// The header: the columns, no rows.
	b = appendUvarint(b, serverData)
	b = appendString(b, "")
	from := len(b)
	b = appendBlockInfo(b)
	b = appendUvarint(b, uint64(len(sampleColumns)))
	b = appendUvarint(b, 0)
	for i, col := range sampleColumns {
		b = appendString(b, "c"+strconv.Itoa(i))
		b = appendString(b, col.typ)
		b = append(b, 0)
	}
	b = squeeze(b, from)
	from = len(b) + 2 // past the packet's type and its empty table name
	b = appendSampleBlock(t, b, c)
	b = squeeze(b, from)
	b = appendUvarint(b, serverProgress)
	for _, v := range []uint64{2, 100, 2, 0, 0, 1000} {
		b = appendUvarint(b, v)
	}
	b = appendUvarint(b, serverProfileEvents)
	b = appendString(b, "")
	b = appendBlockInfo(b)
	b = appendUvarint(b, 2)
	b = appendUvarint(b, 1)
	b = appendString(b, "name")
	b = appendString(b, "String")
	b = append(b, 0)
	b = appendString(b, "InsertedRows")
	b = appendString(b, "value")
	b = appendString(b, "Int64")
	b = append(b, 0)
	b = appendUint64(b, 3)
	from = len(b) + 2
	b = squeeze(appendEmptyServerBlock(b), from)
	return appendUvarint(b, serverEndOfStream)
}

func appendEmptyServerBlock(b []byte) []byte {
	b = appendUvarint(b, serverData)
	b = appendString(b, "")
	b = appendBlockInfo(b)
	b = appendUvarint(b, 0)
	return appendUvarint(b, 0)
}

// readAll reads a result off c, every value as Value gives it.
func readAll(c *Conn) ([][]any, error) {
	r := &Rows{c: c, b: &c.result, row: -1}
	if err := r.begin(); err != nil {
		return nil, err
	}
	var out [][]any
	for r.Next() {
		row := make([]any, len(r.Columns()))
		for i := range row {
			row[i] = r.Value(i)
		}
		out = append(out, row)
	}
	return out, r.Close()
}

func TestRoundTrip(t *testing.T) {
	for _, compress := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "compressed"}[compress], func(t *testing.T) {
			testRoundTrip(t, compress)
		})
	}
}

func testRoundTrip(t *testing.T, compress bool) {
	c := fakeConn(sampleReplyOf(t, compress))
	c.compress = compress
	rows, err := readAll(c)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("%d rows", len(rows))
	}
	for i, col := range sampleColumns {
		for r, want := range col.values {
			got := rows[r][i]
			if !sameValue(got, want) {
				t.Errorf("%s row %d: got %#v, want %#v", col.typ, r, got, want)
			}
		}
	}
	if c.progress.InsertedRows != 3 || c.progress.ReadRows != 2 {
		t.Errorf("progress %+v", c.progress)
	}
	if c.open {
		t.Error("the connection is still busy after the result ended")
	}
}

// sameValue compares a decoded value with the one encoded, which may be of
// another type that means the same: a string for a decimal or a UUID, a
// typed slice for an array.
func sameValue(got, want any) bool {
	switch w := want.(type) {
	case *big.Int:
		g, ok := got.(*big.Int)
		return ok && g.Cmp(w) == 0
	case time.Time:
		g, ok := got.(time.Time)
		return ok && g.Equal(w)
	case []*int32:
		g, ok := got.([]*int32)
		if !ok || len(g) != len(w) {
			return false
		}
		for i := range g {
			if (g[i] == nil) != (w[i] == nil) || g[i] != nil && *g[i] != *w[i] {
				return false
			}
		}
		return true
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			return false
		}
		for i := range g {
			if !sameValue(g[i], w[i]) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(got, want)
}

func TestScanDestinations(t *testing.T) {
	c := fakeConn(sampleReply(t))
	r := &Rows{c: c, b: &c.result, row: -1}
	if err := r.begin(); err != nil {
		t.Fatal(err)
	}
	//lint:ignore SA4000 two rows: each Next reads one
	if !r.Next() || !r.Next() {
		t.Fatal(r.Err())
	}
	var (
		i64   int64
		u8    uint8
		s     string
		f     *float64
		arr   []string
		m     map[string]uint8
		at    time.Time
		dec   string
		big   big.Int
		uuid  [16]byte
		addr  netip.Addr
		tuple struct {
			S string
			N int32
		}
		named int64Named
	)
	scan := func(i int, dest any) {
		t.Helper()
		if err := r.ScanColumn(i, dest); err != nil {
			t.Fatalf("column %d: %v", i, err)
		}
	}
	scan(0, &i64)
	scan(0, &named)
	scan(1, &u8)
	scan(2, &s)
	scan(3, &f)
	scan(6, &arr)
	scan(8, &m)
	scan(9, &at)
	scan(13, &dec)
	scan(15, &big)
	scan(17, &uuid)
	scan(18, &addr)
	scan(24, &tuple)
	if i64 != 1<<40 || named != 1<<40 || u8 != 255 || s != "héllo\tworld" || f == nil || *f != 2.5 ||
		len(arr) != 2 || m["k"] != 9 || at.Year() != 2026 || dec != "12345678.90" ||
		big.BitLen() != 101 || uuid[0] != 0x2b || addr.String() != "255.0.0.1" || tuple.S != "u" || tuple.N != -1 {
		t.Errorf("%v %v %v %q %v %v %v %v %v %v %v %v %+v", i64, named, u8, s, f, arr, m, at, dec, &big, uuid, addr, tuple)
	}
	var small int8
	if err := r.ScanColumn(0, &small); err == nil {
		t.Error("2^40 fit in an int8")
	}
	var notNull string
	if err := r.ScanColumn(5, &notNull); err != nil || notNull != "b" {
		t.Errorf("a LowCardinality(Nullable) value that is not NULL: %q, %v", notNull, err)
	}
	_ = r.Close()
}

type int64Named int64

// TestMalformed feeds replies a hostile or broken server could send. Each
// must end in an error that closes the connection, never a panic, a hang or
// an allocation the size the server asked for.
func TestMalformed(t *testing.T) {
	header := func(typ string, rows uint64) []byte {
		b := appendUvarint(nil, serverData)
		b = appendString(b, "")
		b = appendBlockInfo(b)
		b = appendUvarint(b, 1)
		b = appendUvarint(b, rows)
		b = appendString(b, "c")
		b = appendString(b, typ)
		return append(b, 0)
	}
	cases := map[string][]byte{
		"a string longer than the limit": append(header("String", 1), 0xff, 0xff, 0xff, 0xff, 0x0f),
		"array offsets going back":       appendUint64(appendUint64(header("Array(UInt8)", 2), 5), 4),
		"a LowCardinality index out of its dictionary": func() []byte {
			b := appendUint64(header("LowCardinality(String)", 1), lcSharedDictionaries)
			b = appendUint64(b, lcHasAdditionalKeys)
			b = appendUint64(b, 1)
			b = appendString(b, "only")
			b = appendUint64(b, 1)
			return append(b, 3)
		}(),
		"an unknown type":       header("Variant(String, UInt8)", 1),
		"a type nesting deep":   header(strings.Repeat("Array(", 100)+"UInt8"+strings.Repeat(")", 100), 0),
		"a packet unknown":      appendUvarint(nil, 99),
		"a reply cut short":     header("UInt64", 1000),
		"rows of no columns":    []byte{serverData, 0, 0, 0, 5},
		"a block info field 9":  []byte{serverData, 0, 9},
		"custom serialization":  append(header("UInt8", 1)[:len(header("UInt8", 1))-1], 1),
		"a huge uvarint":        []byte{serverData, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01},
		"an exception too deep": bytes.Repeat(append(appendString(appendString(appendString(appendUint32([]byte{serverException}, 1), "n"), "m"), "s"), 1)[1:], 70),
	}
	cases["an exception too deep"] = append([]byte{serverException}, cases["an exception too deep"]...)
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			c := fakeConn(reply)
			_, err := readAll(c)
			if err == nil {
				t.Fatal("no error")
			}
			if !c.IsClosed() {
				t.Errorf("the connection stayed open after %v", err)
			}
		})
	}
}

// TestException checks a server's exception: it ends the result with the
// error, nested exception and all, and leaves the connection usable.
func TestException(t *testing.T) {
	b := []byte{serverException}
	for i, code := range []uint32{60, 1000} {
		b = appendUint32(b, code)
		b = appendString(b, "DB::Exception")
		b = appendString(b, "DB::Exception: Table x does not exist")
		b = appendString(b, "stack")
		b = append(b, byte(1-i))
	}
	c := fakeConn(b)
	_, err := readAll(c)
	var e *Exception
	if !errors.As(err, &e) || e.Code != CodeUnknownTable || e.Nested == nil || e.Nested.Code != 1000 {
		t.Fatalf("%#v", err)
	}
	if got := e.Error(); got != "clickhouse: code 60: Table x does not exist" {
		t.Errorf("%q", got)
	}
	if c.IsClosed() || c.Busy() {
		t.Error("an exception broke the connection")
	}
}

func TestParseType(t *testing.T) {
	for in, want := range map[string]string{
		"Array(Nullable(String))":                  "Array[Nullable[String]]",
		"Map(String, Array(UInt8))":                "Map[String Array[UInt8]]",
		"Tuple(a String, `b c` Int8)":              "Tuple[a:String b c:Int8]",
		"Tuple(DateTime64(3, 'UTC'), Int8)":        "Tuple[DateTime64(3, 'UTC') Int8]",
		"Enum8('a,b' = 1, 'c\\')' = 2)":            "Enum8('a,b' = 1, 'c\\')' = 2)",
		"SimpleAggregateFunction(sum, UInt64)":     "SimpleAggregateFunction[UInt64]",
		"LowCardinality(Nullable(FixedString(2)))": "LowCardinality[Nullable[FixedString(2)]]",
	} {
		typ, err := parseType(in)
		if err != nil {
			t.Fatal(in, err)
		}
		if got := describe(typ); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
	for _, bad := range []string{"Array(String", "Enum8('a = 1)", "Tuple(a String))("} {
		if _, err := parseType(bad); err == nil {
			t.Errorf("%s parsed", bad)
		}
	}
}

func describe(t *typeInfo) string {
	if len(t.elems) == 0 {
		return t.text
	}
	parts := make([]string, len(t.elems))
	for i, e := range t.elems {
		parts[i] = describe(e)
		if len(t.names) > i && t.names[i] != "" {
			parts[i] = t.names[i] + ":" + parts[i]
		}
	}
	return t.base + "[" + strings.Join(parts, " ") + "]"
}

func TestRewritePlaceholders(t *testing.T) {
	cases := []struct {
		sql  string
		args []any
		want string
	}{
		{"SELECT ?", []any{"a"}, "SELECT {p1:String}"},
		{"SELECT 1-?", []any{-5}, "SELECT 1-(-5)"},
		{"SELECT ?, ?", []any{uint8(1), 2.5}, "SELECT 1, 2.5"},
		{"SELECT '?', \"?\", `?` -- ?\n, /* ? */ ?", []any{true}, "SELECT '?', \"?\", `?` -- ?\n, /* ? */ true"},
		{"SELECT 'it''s ?', ?", []any{nil}, "SELECT 'it''s ?', {p1:Nullable(String)}"},
		{"SELECT 'a\\'?', ?", []any{time.Unix(0, 0)}, "SELECT 'a\\'?', {p1:DateTime64(9, 'UTC')}"},
		{"SELECT ?", []any{[]string{"x"}}, "SELECT {p1:Array(String)}"},
		{"SELECT ?", []any{ptr(int64(3))}, "SELECT 3"},
		{"SELECT ?", []any{(*string)(nil)}, "SELECT {p1:Nullable(String)}"},
	}
	for _, tc := range cases {
		var b binder
		got, _, err := b.bind(tc.sql, tc.args, true)
		if err != nil || got != tc.want {
			t.Errorf("%q: %q, %v; want %q", tc.sql, got, err, tc.want)
		}
	}
	var b binder
	for _, bad := range []struct {
		sql  string
		args []any
	}{
		{"SELECT ?", []any{1, 2}},
		{"SELECT ?, ?", []any{1}},
		{"SELECT ?", []any{struct{}{}}},
		{"SELECT {x:Int8}", []any{Named("x", 1), 2}},
	} {
		if _, _, err := b.bind(bad.sql, bad.args, true); err == nil {
			t.Errorf("%q %v bound", bad.sql, bad.args)
		}
	}
	if _, _, err := b.bind("SELECT ?", []any{1}, false); !errors.Is(err, errNoParameters) {
		t.Errorf("an old server took parameters: %v", err)
	}
}

// TestParamText checks what a parameter's value goes as: the escaped text
// format, quoted, which the server unquotes and then unescapes. A value
// that escaped only once came back with its backslashes eaten.
func TestParamText(t *testing.T) {
	cases := []struct {
		value any
		want  string
	}{
		{"a\tb\\c'd\n", `'a\\tb\\\\c\'d\\n'`},
		{[]string{"x'y", "z\\"}, `'[\'x\\\'y\',\'z\\\\\']'`},
		{[]any{1, nil}, ``},
		{time.Date(2026, 1, 2, 3, 4, 5, 6, time.FixedZone("x", 3600)), `'2026-01-02 02:04:05.000000006'`},
		{netip.MustParseAddr("::1"), `'::1'`},
	}
	for _, tc := range cases {
		typ, text := appendParamText(nil, tc.value)
		if tc.want == "" {
			if typ != "" {
				t.Errorf("%v bound as %s", tc.value, typ)
			}
			continue
		}
		p := appendParam(nil, "p", text)
		// Skip the name, the flags and the length.
		got := string(p[1+1+1+1:])
		if n := len(text); n > 120 {
			t.Fatal("long")
		}
		if got != tc.want {
			t.Errorf("%v: %s, want %s", tc.value, got, tc.want)
		}
	}
}

func TestBatchInsert(t *testing.T) {
	for sql, want := range map[string]string{
		"INSERT INTO t":                      "INSERT INTO t VALUES",
		"insert into t (a, b);":              "insert into t (a, b) VALUES",
		"INSERT INTO t VALUES":               "INSERT INTO t VALUES",
		"INSERT INTO t (a, b) VALUES (?, ?)": "INSERT INTO t (a, b) VALUES",
		"INSERT INTO t VALUES (1, ?)":        "",
		"INSERT INTO t SELECT * FROM u":      "",
		"INSERT INTO t FORMAT CSV":           "",
		"SELECT 1":                           "",
	} {
		got, ok := BatchInsert(sql)
		if ok != (want != "") || got != want {
			t.Errorf("%q: %q %v, want %q", sql, got, ok, want)
		}
	}
}

// TestAppendRollsBack checks that a row whose third value is refused leaves
// nothing of its first two behind, which would shift every later row.
func TestAppendRollsBack(t *testing.T) {
	c := fakeConn(nil)
	b := &Batch{c: c, columns: []Column{{Name: "a"}, {Name: "b"}, {Name: "c"}}}
	for _, typ := range []string{"Array(String)", "LowCardinality(String)", "UInt8"} {
		tt, _ := parseType(typ)
		e, err := newEncoder(c, tt)
		if err != nil {
			t.Fatal(err)
		}
		b.encoders = append(b.encoders, e)
	}
	if err := b.Append([]string{"x"}, "k", 1); err != nil {
		t.Fatal(err)
	}
	if err := b.Append([]string{"y", "z"}, "k2", 300); err == nil {
		t.Fatal("300 fit in a UInt8")
	}
	for i, e := range b.encoders {
		if e.rows() != 1 {
			t.Errorf("column %d kept %d rows", i, e.rows())
		}
	}
	if arr := b.encoders[0].(*arrayEncoder); arr.inner.rows() != 1 {
		t.Errorf("the array kept %d elements", arr.inner.rows())
	}
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("clickhouse://u:p%40ss@db:9440/analytics?secure=true&dial_timeout=2s&max_execution_time=60&compress=lz4")
	if err != nil {
		t.Fatal(err)
	}
	if c.Host != "db" || c.Port != 9440 || c.User != "u" || c.Password != "p@ss" || c.Database != "analytics" ||
		c.TLS == nil || c.TLS.ServerName != "db" || c.DialTimeout != 2*time.Second ||
		len(c.Settings) != 1 || c.Settings["max_execution_time"] != "60" {
		t.Errorf("%+v", c)
	}
	for _, bad := range []string{"postgres://x", "clickhouse://h:port/", "clickhouse://h/?dial_timeout=x", ":"} {
		if _, err := ParseConfig(bad); err == nil {
			t.Errorf("%q parsed", bad)
		} else if strings.Contains(err.Error(), "p@ss") {
			t.Errorf("the error shows the password: %v", err)
		}
	}
}

func FuzzReadReply(f *testing.F) {
	f.Add(sampleReply(f))
	f.Add(sampleReplyOf(f, true))
	f.Add([]byte{serverData, 0, 1, 0, 2, 0xff, 0xff, 0xff, 0xff, 0, 1, 1, 1, 'c', 6, 'S', 't', 'r', 'i', 'n', 'g', 0, 1, 'x'})
	f.Fuzz(func(t *testing.T, reply []byte) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = readAll(fakeConn(reply))
			c := fakeConn(reply)
			c.compress = true
			_, _ = readAll(c)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("hung")
		}
	})
}

func FuzzParseType(f *testing.F) {
	for _, col := range sampleColumns {
		f.Add(col.typ)
	}
	f.Fuzz(func(t *testing.T, s string) {
		typ, err := parseType(s)
		if err != nil {
			return
		}
		c := fakeConn(nil)
		_, _ = newColumn(c, typ)
		_, _ = newEncoder(c, typ)
	})
}

func FuzzParseConfig(f *testing.F) {
	f.Add("clickhouse://u:p@db:9000/x?secure=true&skip_verify=1&max_threads=2")
	f.Fuzz(func(t *testing.T, s string) {
		_, _ = ParseConfig(s)
	})
}

// TestClaimedRowsCostNothing sends a block that claims a million strings and
// holds one. The spans of all of them used to be allocated up front.
func TestClaimedRowsCostNothing(t *testing.T) {
	b := appendUvarint(nil, serverData)
	b = appendString(b, "")
	b = appendBlockInfo(b)
	b = appendUvarint(b, 1)
	b = appendUvarint(b, 1000000)
	b = appendString(b, "c")
	b = appendString(b, "String")
	b = append(b, 0)
	b = appendString(b, "only")
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	c := fakeConn(b)
	c.maxBlock = 1 << 30
	before := stats.TotalAlloc
	_, _ = readAll(c)
	runtime.ReadMemStats(&stats)
	if grown := stats.TotalAlloc - before; grown > 4<<20 {
		t.Errorf("reading the block allocated %d bytes", grown)
	}
}

func appendUint32(b []byte, v uint32) []byte { return binary.LittleEndian.AppendUint32(b, v) }
