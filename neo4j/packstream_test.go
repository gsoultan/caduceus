// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"bytes"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func roundTrip(t *testing.T, utc bool, v any) any {
	t.Helper()
	p := packer{utc: utc}
	if err := p.value(v, 0); err != nil {
		t.Fatalf("pack %#v: %v", v, err)
	}
	u := unpacker{buf: p.buf}
	got, err := u.value(0)
	if err != nil {
		t.Fatalf("unpack %#v: %v", v, err)
	}
	if u.pos != len(p.buf) {
		t.Fatalf("%#v: %d of %d bytes read", v, u.pos, len(p.buf))
	}
	return got
}

func TestPackStreamRoundTrip(t *testing.T) {
	ints := []int64{0, 1, -1, -16, -17, 127, 128, -128, -129, 32767, 32768, -32769, math.MaxInt32, math.MinInt32 - 1, math.MaxInt64, math.MinInt64}
	for _, n := range ints {
		if got := roundTrip(t, true, n); got != n {
			t.Errorf("%d -> %v", n, got)
		}
	}
	for _, n := range []int{15, 16, 255, 256, 65535, 65536} {
		s := strings.Repeat("a", n)
		if got := roundTrip(t, true, s); got != s {
			t.Errorf("string of %d", n)
		}
		list := make([]any, n)
		for i := range list {
			list[i] = int64(i % 100)
		}
		if got := roundTrip(t, true, list); !reflect.DeepEqual(got, list) {
			t.Errorf("list of %d", n)
		}
		m := make(map[string]any, min(n, 300))
		for i := range min(n, 300) {
			m[strings.Repeat("k", i+1)] = int64(i)
		}
		if got := roundTrip(t, true, m); !reflect.DeepEqual(got, m) {
			t.Errorf("map of %d", len(m))
		}
		b := bytes.Repeat([]byte{7}, n)
		if got := roundTrip(t, true, b); !bytes.Equal(got.([]byte), b) {
			t.Errorf("bytes of %d", n)
		}
	}
	plain := []any{nil, true, false, 1.5, math.Inf(-1), "", []any{}, map[string]any{},
		NewDate(1, 1, 1), NewDate(9999, 12, 31), NewDate(1969, 7, 20),
		NewLocalTime(23, 59, 59, 999999999), OffsetTime{Time: NewLocalTime(1, 0, 0, 0), Offset: -90 * time.Minute},
		NewLocalDateTime(time.Date(1900, 1, 1, 0, 0, 0, 1, time.UTC)),
		Duration{Months: -1, Days: 2, Seconds: -3, Nanos: 4}, Point2D{SRID: 7203, X: 1, Y: -1}, Point3D{SRID: 4979, X: 1, Y: 2, Z: 3}}
	for _, v := range plain {
		for _, utc := range []bool{true, false} {
			if got := roundTrip(t, utc, v); !reflect.DeepEqual(got, v) {
				t.Errorf("%#v -> %#v", v, got)
			}
		}
	}
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Skip(err)
	}
	for _, tm := range []time.Time{
		time.Date(2024, 3, 31, 2, 30, 0, 5, time.UTC),
		time.Date(2024, 3, 31, 2, 30, 0, 5, time.FixedZone("x", 5*3600+1800)),
		time.Date(2024, 10, 27, 2, 30, 0, 0, berlin),
		time.Date(1800, 1, 1, 0, 0, 0, 0, berlin),
	} {
		for _, utc := range []bool{true, false} {
			got, ok := roundTrip(t, utc, tm).(time.Time)
			_, wo := tm.Zone()
			if !ok || !got.Equal(tm) {
				t.Errorf("utc %v: %v -> %v", utc, tm, got)
				continue
			}
			if _, gotOff := got.Zone(); gotOff != wo {
				t.Errorf("utc %v: %v offset %d", utc, tm, gotOff)
			}
		}
	}
	if got := roundTrip(t, true, -1500*time.Millisecond); got != (Duration{Seconds: -2, Nanos: 500_000_000}) {
		t.Errorf("negative time.Duration -> %#v", got)
	}
}

func TestPackRefuses(t *testing.T) {
	deep := any(int64(1))
	for range maxDepth + 2 {
		deep = []any{deep}
	}
	for _, v := range []any{struct{}{}, make(chan int), map[int]any{1: 1}, uint64(math.MaxUint64), deep, Node{}, LocalTime(-1), LocalTime(24 * time.Hour)} {
		p := packer{}
		if err := p.value(v, 0); !errors.Is(err, ErrUnsupportedValue) {
			t.Errorf("%T = %v", v, err)
		}
	}
}

func TestUnpackMalformed(t *testing.T) {
	for _, b := range [][]byte{
		{}, {markerInt16, 1}, {markerString8, 5, 'a'}, {markerList32, 0xFF, 0xFF, 0xFF, 0xFF},
		{markerMap8, 1, 1, 1}, {0xB1, tagDate, 0x80}, {0xB3, tagNode, 1, 0x90}, {0xE0},
		{0xB3, tagPath, 0x90, 0x90, 0x90},
		{0xB3, tagDateTime, 0, 0, markerInt32, 0x7F, 0xFF, 0xFF, 0xFF},
	} {
		u := unpacker{buf: b}
		if v, err := u.value(0); err == nil {
			t.Errorf("% x read as %#v", b, v)
		}
	}
	nested := bytes.Repeat([]byte{0x91}, maxDepth+5)
	u := unpacker{buf: append(nested, 1)}
	if _, err := u.value(0); !errors.Is(err, ErrMalformed) {
		t.Errorf("nesting = %v", err)
	}
}

func TestPathDirections(t *testing.T) {
	a, b, c := Node{ID: 1, ElementID: "a"}, Node{ID: 2, ElementID: "b"}, Node{ID: 3, ElementID: "c"}
	r1, r2 := Relationship{ID: 10, Type: "X"}, Relationship{ID: 11, Type: "Y"}
	p, ok := decodePath([]any{[]any{a, b, c}, []any{r1, r2}, []any{int64(1), int64(1), int64(-2), int64(2)}})
	if !ok || len(p.Nodes) != 3 || p.Relationships[0].StartID != 1 || p.Relationships[0].EndID != 2 || p.Relationships[1].StartID != 3 || p.Relationships[1].EndElementID != "b" {
		t.Fatalf("path = %+v, %v", p, ok)
	}
	for _, bad := range [][]any{{int64(0), int64(1)}, {int64(3), int64(1)}, {int64(1), int64(5)}, {int64(1)}} {
		if _, ok := decodePath([]any{[]any{a, b}, []any{r1}, bad}); ok {
			t.Errorf("indices %v accepted", bad)
		}
	}
}

func TestScan(t *testing.T) {
	r := &Record{Keys: []string{"a", "b", "c", "d", "e", "f"}, Values: []any{int64(300), nil, []any{int64(1), int64(2)}, map[string]any{"x": 1.5}, NewDate(2020, 1, 2), "s"}}
	r.index = map[string]int{"a": 0, "b": 1, "c": 2, "d": 3, "e": 4, "f": 5}
	var a int16
	var b *string
	var c []int
	var d map[string]float64
	var e time.Time
	var f string
	if err := r.Scan(&a, &b, &c, &d, &e, &f); err != nil {
		t.Fatal(err)
	}
	if a != 300 || b != nil || !reflect.DeepEqual(c, []int{1, 2}) || d["x"] != 1.5 || e.Day() != 2 || f != "s" {
		t.Errorf("scanned %v %v %v %v %v %v", a, b, c, d, e, f)
	}
	var i8 int8
	if err := r.Scan(&i8, nil, nil, nil, nil, nil); err == nil {
		t.Error("300 into int8")
	}
	var s string
	if err := r.Scan(nil, &s, nil, nil, nil, nil); !errors.Is(err, ErrNull) {
		t.Errorf("NULL into string = %v", err)
	}
	if err := r.Scan(&a); err == nil {
		t.Error("too few destinations")
	}
	if v, err := Get[[]int64](r, "c"); err != nil || len(v) != 2 {
		t.Errorf("Get = %v, %v", v, err)
	}
	if _, err := Get[int](r, "zz"); err == nil {
		t.Error("Get of a missing column")
	}
}

func FuzzUnpack(f *testing.F) {
	for _, seed := range [][]byte{{0xB1, 0x70, 0xA0}, {0x93, 1, 2, 3}, {0xB3, tagPath, 0x91, 0xB4, tagNode, 1, 0x90, 0xA0, 0x80, 0x90, 0x90}} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		u := unpacker{buf: b}
		v, err := u.value(0)
		if err != nil {
			return
		}
		// What decodes packs again, unless it holds a graph value.
		p := packer{utc: true}
		_ = p.value(v, 0)
	})
}
