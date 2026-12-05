// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package qdrant

import (
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	pw "github.com/gsoultan/caduceus/internal/protowire"
)

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("qdrants://k%40y@db.example.com?timeout=5s")
	if err != nil || c.Address != "db.example.com:6334" || c.APIKey != "k@y" || c.TLS == nil || c.TLS.ServerName != "db.example.com" || c.Timeout.Seconds() != 5 {
		t.Fatalf("config = %+v, %v", c, err)
	}
	c, err = ParseConfig("qdrant://[::1]:7000?api_key=x&tls=insecure")
	if err != nil || c.Address != "[::1]:7000" || c.APIKey != "x" || !c.TLS.InsecureSkipVerify {
		t.Fatalf("config = %+v, %v", c, err)
	}
	for _, bad := range []string{"", "http://h", "qdrant://", "qdrant://h:0", "qdrant://a,b", "qdrant://h?x=1", "qdrant://h?tls=maybe", "qdrant://h?timeout=-1s", "qdrant://%zz@h"} {
		if _, err := ParseConfig(bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%q = %v", bad, err)
		}
	}
	if _, err := ParseConfig("qdrant://s3cret%zz@h"); err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("the error quotes the key: %v", err)
	}
}

func TestPayloadRoundTrip(t *testing.T) {
	type named string
	in := map[string]any{
		"nil": nil, "b": true, "i": 42, "neg": int64(-7), "u": uint32(9), "f": 1.25, "f32": float32(0.5), "s": "héllo",
		"list": []any{1, "two", []int{3}}, "strs": []string{"x"}, "map": map[string]int{"k": 1}, "nested": map[string]any{"deep": map[string]any{"x": false}},
		"named": named("n"), "ptr": func() *int { i := 5; return &i }(), "nilptr": (*int)(nil),
	}
	var e pw.Encoder
	if err := encodeMap(&e, 3, in, 0); err != nil {
		t.Fatal(err)
	}
	out := map[string]any{}
	if err := pw.Each(e.Buf, func(f pw.Field) error { return decodeMapEntry(f.Bytes, out, 0) }); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"nil": nil, "b": true, "i": int64(42), "neg": int64(-7), "u": int64(9), "f": 1.25, "f32": 0.5, "s": "héllo",
		"list": []any{int64(1), "two", []any{int64(3)}}, "strs": []any{"x"}, "map": map[string]any{"k": int64(1)}, "nested": map[string]any{"deep": map[string]any{"x": false}},
		"named": "n", "ptr": int64(5), "nilptr": nil,
	}
	if !reflect.DeepEqual(out, want) {
		t.Errorf("round trip:\n got %#v\nwant %#v", out, want)
	}
	for _, bad := range []any{make(chan int), map[int]int{1: 1}, uint64(math.MaxUint64)} {
		var e pw.Encoder
		if err := encodeMap(&e, 3, map[string]any{"x": bad}, 0); !errors.Is(err, ErrUnsupportedValue) {
			t.Errorf("%T = %v", bad, err)
		}
	}
	deep := any(1)
	for range maxDepth + 2 {
		deep = []any{deep}
	}
	if err := encodeMap(&e, 3, map[string]any{"x": deep}, 0); !errors.Is(err, ErrUnsupportedValue) {
		t.Errorf("deep nesting = %v", err)
	}
	if err := (&Filter{Must: []Condition{{}}}).encode(&e, 1); err == nil {
		t.Error("a zero Condition was encoded")
	}
}

func FuzzDecodePoint(f *testing.F) {
	var e pw.Encoder
	p := Point{ID: NumID(1), Vector: []float32{1, 2}, Payload: map[string]any{"a": []any{1, map[string]any{"b": "c"}}}}
	_ = p.encode(&e)
	f.Add(e.Buf)
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = decodePoint(b, 4, 3)
		_, _, _ = decodeVectorOutput(b)
		_, _ = decodeValue(b, 0)
	})
}

func FuzzParseConfig(f *testing.F) {
	f.Add("qdrant://k@h:1?tls=true")
	f.Fuzz(func(t *testing.T, s string) {
		if c, err := ParseConfig(s); err == nil && c.Address == "" {
			t.Fatal("no address")
		}
	})
}
