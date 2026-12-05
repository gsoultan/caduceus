// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package thrift

import (
	"bufio"
	"bytes"
	"errors"
	"math"
	"reflect"
	"testing"
)

func reader(b []byte, max int64) *Reader {
	return NewReader(bufio.NewReaderSize(bytes.NewReader(b), 16), max)
}

func TestRoundTrip(t *testing.T) {
	var w Writer
	w.MessageBegin("Call", Reply, 7)
	w.Field(Bool, 1)
	w.Bool(true)
	w.Field(Byte, 2)
	w.Byte(-3)
	w.Field(I16, 3)
	w.I16(-300)
	w.Field(I32, 4)
	w.I32(1 << 20)
	w.Field(I64, 5)
	w.I64(math.MinInt64)
	w.Field(Double, 6)
	w.Double(2.5)
	w.Field(String, 7)
	w.String("héllo")
	w.Field(List, 8)
	w.ListBegin(I64, 3)
	w.I64(1)
	w.I64(2)
	w.I64(3)
	w.Field(Map, 9)
	w.StringMap(map[string]string{"k": "v"})
	w.Field(List, 10)
	w.ListBegin(Bool, 40)
	for i := range 40 {
		w.Bool(i%3 == 0)
	}
	w.Field(Struct, 11)
	w.Field(List, 1)
	w.ListBegin(List, 1)
	w.ListBegin(String, 1)
	w.String("deep")
	w.FieldStop()
	w.FieldStop()
	s, err := reader(w.B, 1<<20).Reply("Call", 7)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Bool(1) || s[2] != int8(-3) || s[3] != int16(-300) || s[4] != int32(1<<20) || s[5] != int64(math.MinInt64) ||
		s[6] != 2.5 || s.Str(7) != "héllo" || !reflect.DeepEqual(s[8], []int64{1, 2, 3}) {
		t.Fatalf("%#v", s)
	}
	m := s[9].(MapValue)
	if string(m.Keys[0].([]byte)) != "k" || string(m.Values[0].([]byte)) != "v" {
		t.Fatalf("%#v", m)
	}
	if b := s[10].([]bool); len(b) != 40 || !b[39] || b[38] {
		t.Fatalf("%v", b)
	}
	if n, ok := s.Int(4); !ok || n != 1<<20 {
		t.Fatal(n)
	}
	inner := s.Struct(11)[1].([]any)[0].([][]byte)
	if string(inner[0]) != "deep" {
		t.Fatal(inner)
	}
}

func TestLimits(t *testing.T) {
	var w Writer
	w.MessageBegin("Big", Reply, 1)
	w.Field(String, 1)
	w.String(string(make([]byte, 100)))
	w.FieldStop()
	if _, err := reader(w.B, 50).Reply("Big", 1); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("error %v", err)
	}
	// A count no bytes back is refused before anything is allocated.
	huge := append([]byte{}, w.B[:15]...)
	huge = append(huge, List, 0, 1, I64, 0x7f, 0xff, 0xff, 0xff)
	if _, err := reader(huge, 1<<20).Reply("Big", 1); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("error %v", err)
	}
	neg := append([]byte{}, w.B[:15]...)
	neg = append(neg, String, 0, 1, 0xff, 0xff, 0xff, 0xff)
	if _, err := reader(neg, 1<<20).Reply("Big", 1); !errors.Is(err, ErrProtocol) {
		t.Fatalf("error %v", err)
	}
	var e Writer
	e.MessageBegin("Big", Exception, 1)
	e.Field(String, 1)
	e.String("Invalid method name")
	e.Field(I32, 2)
	e.I32(1)
	e.FieldStop()
	_, err := reader(e.B, 1<<20).Reply("Big", 1)
	var app *AppError
	if !errors.As(err, &app) || app.Message != "Invalid method name" || app.Type != 1 {
		t.Fatalf("error %v", err)
	}
}

func FuzzReader(f *testing.F) {
	var w Writer
	w.MessageBegin("M", Reply, 1)
	w.Field(Map, 1)
	w.StringMap(map[string]string{"a": "b"})
	w.Field(List, 2)
	w.ListBegin(Struct, 1)
	w.FieldStop()
	w.FieldStop()
	f.Add(w.B)
	f.Add([]byte("\x00\x00\x00\x01M\x02\x00\x00\x00\x01\x00"))
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = reader(b, 1<<16).Reply("M", 1)
	})
}
