// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"math/big"
	"net"
	"reflect"
	"testing"
	"time"
)

func TestVarintRoundTrip(t *testing.T) {
	for _, n := range []int64{0, 1, -1, 127, 128, -128, -129, 255, 256, -32768, 1 << 40, -(1 << 40)} {
		b := appendVarint(nil, big.NewInt(n))
		if got := varint(b); got.Int64() != n {
			t.Errorf("%d: % x decodes to %s", n, b, got)
		}
	}
	if b := appendVarint(nil, big.NewInt(-128)); len(b) != 1 || b[0] != 0x80 {
		t.Errorf("-128 = % x", b)
	}
	if b := appendVarint(nil, big.NewInt(128)); len(b) != 2 || b[0] != 0 || b[1] != 0x80 {
		t.Errorf("128 = % x", b)
	}
}

func TestVintRoundTrip(t *testing.T) {
	for _, n := range []int64{0, 1, -1, 63, 64, -65, 1 << 20, -(1 << 40), 1<<63 - 1, -1 << 63} {
		b := appendVint(nil, n)
		r := vintReader{b: b}
		if got := r.signed(); got != n || r.err || len(r.b) != 0 {
			t.Errorf("%d: % x decodes to %d", n, b, got)
		}
	}
}

func TestDecimal(t *testing.T) {
	for _, s := range []string{"0", "1.50", "-0.001", "123456789012345678901234567890.5", "-7"} {
		d, err := ParseDecimal(s)
		if err != nil || d.String() != s {
			t.Errorf("%s: %v %v", s, d, err)
		}
	}
	if d, _ := ParseDecimal("1.5e3"); d.String() != "1500" {
		t.Errorf("1.5e3 = %s", d)
	}
}

func TestEncodeDecode(t *testing.T) {
	ts := time.UnixMilli(1700000000123).UTC()
	list := Type{ID: TypeList, Elem: &Type{ID: TypeInt}}
	mapT := Type{ID: TypeMap, Key: &Type{ID: TypeVarchar}, Elem: &Type{ID: TypeBigint}}
	udt := Type{ID: TypeUDT, Fields: []Field{{"street", Type{ID: TypeVarchar}}, {"zip", Type{ID: TypeInt}}}}
	tuple := Type{ID: TypeTuple, Elems: []Type{{ID: TypeInt}, {ID: TypeVarchar}}}
	vec := Type{ID: TypeCustom, Elem: &Type{ID: TypeFloat}, Dimension: 3}
	cases := []struct {
		t    Type
		in   any
		want any
	}{
		{Type{ID: TypeInt}, 42, int32(42)},
		{Type{ID: TypeBigint}, int64(-5), int64(-5)},
		{Type{ID: TypeSmallint}, 7, int16(7)},
		{Type{ID: TypeTinyint}, -3, int8(-3)},
		{Type{ID: TypeVarchar}, "héllo", "héllo"},
		{Type{ID: TypeBoolean}, true, true},
		{Type{ID: TypeDouble}, 1.25, 1.25},
		{Type{ID: TypeFloat}, float32(2.5), float32(2.5)},
		{Type{ID: TypeTimestamp}, ts, ts},
		{Type{ID: TypeDate}, time.Date(1969, 7, 20, 15, 0, 0, 0, time.UTC), time.Date(1969, 7, 20, 0, 0, 0, 0, time.UTC)},
		{Type{ID: TypeTime}, 90 * time.Minute, 90 * time.Minute},
		{Type{ID: TypeInet}, "10.1.2.3", net.IP{10, 1, 2, 3}},
		{Type{ID: TypeDuration}, Duration{1, -2, 3}, Duration{1, -2, 3}},
		{list, []int{1, 2}, []any{int32(1), int32(2)}},
		{mapT, map[string]int64{"a": 1}, map[any]any{"a": int64(1)}},
		{udt, map[string]any{"street": "Main", "zip": 12345}, map[string]any{"street": "Main", "zip": int32(12345)}},
		{tuple, []any{1, "x"}, []any{int32(1), "x"}},
		{vec, []float32{1, 2, 3}, []float32{1, 2, 3}},
	}
	for _, c := range cases {
		b, err := encode(&c.t, c.in)
		if err != nil {
			t.Errorf("%s encode %v: %v", &c.t, c.in, err)
			continue
		}
		got, err := decode(&c.t, b)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %#v decodes to %#v, %v", &c.t, c.in, got, err)
		}
	}
	if _, err := encode(&Type{ID: TypeTinyint}, 300); err == nil {
		t.Error("300 encoded as tinyint")
	}
}

func TestScanInto(t *testing.T) {
	type addr struct {
		Street string
		Zip    int `cql:"zip"`
	}
	udt := Type{ID: TypeUDT, Fields: []Field{{"street", Type{ID: TypeVarchar}}, {"zip", Type{ID: TypeInt}}}}
	b, _ := encode(&udt, addr{"Main", 9})
	var a addr
	if err := scanValue(&udt, b, &a); err != nil || a != (addr{"Main", 9}) {
		t.Fatalf("%+v %v", a, err)
	}
	set := Type{ID: TypeSet, Elem: &Type{ID: TypeVarchar}}
	b, _ = encode(&set, []string{"x", "y"})
	var m map[string]bool
	if err := scanValue(&set, b, &m); err != nil || !m["x"] || !m["y"] {
		t.Fatalf("%v %v", m, err)
	}
	var n int64
	b, _ = encode(&Type{ID: TypeBigint}, int64(1)<<40)
	if err := scanValue(&Type{ID: TypeBigint}, b, &n); err != nil || n != 1<<40 {
		t.Fatalf("%d %v", n, err)
	}
	var small int8
	if err := scanValue(&Type{ID: TypeBigint}, b, &small); err == nil {
		t.Fatal("overflow not reported")
	}
	var p *string
	if err := scanValue(&Type{ID: TypeVarchar}, nil, &p); err != nil || p != nil {
		t.Fatal("null into pointer")
	}
}

func TestTimeUUID(t *testing.T) {
	now := time.Now().Truncate(100 * time.Nanosecond).UTC()
	u := TimeUUID(now)
	if u.Version() != 1 || !u.Time().Equal(now) {
		t.Fatalf("%s: version %d time %v", u, u.Version(), u.Time())
	}
	p, err := ParseUUID(u.String())
	if err != nil || p != u {
		t.Fatalf("parse %s: %v", u, err)
	}
	if MinTimeUUID(now).Time() != now || MaxTimeUUID(now).Time() != now {
		t.Fatal("min/max time")
	}
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("scylla://u:p%40ss@a:9043,b/ks?consistency=one&local_dc=dc1&discovery=false&connect_timeout=3s&tls=skip-verify")
	if err != nil {
		t.Fatal(err)
	}
	if c.Username != "u" || c.Password != "p@ss" || len(c.Hosts) != 2 || c.Keyspace != "ks" || c.Consistency != One || !c.ConsistencySet || c.LocalDC != "dc1" || !c.DisableDiscovery || c.ConnectTimeout != 3*time.Second || c.TLS == nil || !c.TLS.InsecureSkipVerify {
		t.Fatalf("%+v", c)
	}
	d := c.withDefaults()
	if d.address("b") != "b:9042" || d.address("a:9043") != "a:9043" {
		t.Fatal(d.address("b"))
	}
	for _, bad := range []string{"http://x", "cassandra://", "cassandra://h?nope=1", "cassandra://h?consistency=most"} {
		if _, err := ParseConfig(bad); err == nil {
			t.Errorf("%s parsed", bad)
		}
	}
}

func FuzzParseConfig(f *testing.F) {
	f.Add("cassandra://u:p@h1,h2:9043/ks?consistency=quorum&page_size=10")
	f.Fuzz(func(t *testing.T, s string) { _, _ = ParseConfig(s) })
}

// FuzzDecode feeds arbitrary values to every type, nested ones included:
// decoding must fail cleanly, never panic.
func FuzzDecode(f *testing.F) {
	f.Add(uint16(TypeList), []byte{0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 1})
	f.Add(uint16(TypeDuration), []byte{2, 4, 6})
	f.Fuzz(func(t *testing.T, id uint16, b []byte) {
		types := []Type{
			{ID: TypeID(id)},
			{ID: TypeList, Elem: &Type{ID: TypeID(id)}},
			{ID: TypeMap, Key: &Type{ID: TypeVarchar}, Elem: &Type{ID: TypeID(id)}},
			{ID: TypeUDT, Fields: []Field{{"a", Type{ID: TypeID(id)}}}},
			{ID: TypeCustom, Elem: &Type{ID: TypeVarchar}, Dimension: 2},
		}
		for i := range types {
			_, _ = decode(&types[i], b)
		}
		r := reader{b: b}
		r.readMetadata(false)
		r = reader{b: b}
		r.readMetadata(true)
		_ = parseError(b)
	})
}
