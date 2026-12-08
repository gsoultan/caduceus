// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"
)

// The spec's own example: {"hello": "world"}.
func TestMarshalHelloWorld(t *testing.T) {
	b, err := Marshal(D{{"hello", "world"}})
	if err != nil {
		t.Fatal(err)
	}
	want, _ := hex.DecodeString("160000000268656c6c6f0006000000776f726c640000")
	if !bytes.Equal(b, want) {
		t.Fatalf("got %x\nwant %x", b, want)
	}
}

func TestRoundTripEveryType(t *testing.T) {
	id := NewObjectID()
	dec, _ := ParseDecimal128("1234.5678")
	now := time.UnixMilli(time.Now().UnixMilli()).UTC()
	doc := D{
		{"double", 3.25},
		{"string", "héllo\x00world"},
		{"doc", D{{"a", int32(1)}}},
		{"array", A{int32(1), "two", 3.0}},
		{"binary", Binary{Subtype: BinaryUUID, Data: bytes.Repeat([]byte{7}, 16)}},
		{"old", Binary{Subtype: BinaryOld, Data: []byte{1, 2, 3}}},
		{"undefined", Undefined{}},
		{"oid", id},
		{"bool", true},
		{"date", NewDateTime(now)},
		{"null", nil},
		{"regex", Regex{Pattern: "^a.*", Options: "im"}},
		{"dbptr", DBPointer{DB: "db.c", Pointer: id}},
		{"js", JavaScript("function(){}")},
		{"symbol", Symbol("sym")},
		{"cws", CodeWithScope{Code: "x", Scope: D{{"x", int32(1)}}}},
		{"int32", int32(-7)},
		{"ts", Timestamp{T: 100, I: 2}},
		{"int64", int64(1) << 40},
		{"decimal", dec},
		{"min", MinKey{}},
		{"max", MaxKey{}},
	}
	b, err := Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := Raw(b).Validate(); err != nil {
		t.Fatal(err)
	}
	var got D
	if err := Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, doc) {
		t.Fatalf("got  %#v\nwant %#v", got, doc)
	}
	b2, err := Marshal(got)
	if err != nil || !bytes.Equal(b, b2) {
		t.Fatalf("re-encoding differs: %v", err)
	}
	if v := Raw(b).Lookup("doc", "a"); v.Type != TypeInt32 {
		t.Fatalf("Lookup doc.a = %v", v)
	}
	if v := Raw(b).Lookup("array", "1"); v.String() != `"two"` {
		t.Fatalf("Lookup array.1 = %s", v)
	}
}

type inner struct {
	N int `bson:"n"`
}

type record struct {
	ID       ObjectID       `bson:"_id,omitempty"`
	Name     string         `bson:"name"`
	Age      int            `bson:"age,minsize"`
	Tags     []string       `bson:"tags,omitempty"`
	When     time.Time      `bson:"when"`
	Ptr      *inner         `bson:"ptr"`
	Inner    inner          `bson:"inner"`
	Skipped  string         `bson:"-"`
	Untagged float64        //
	Price    Decimal128     `bson:"price"`
	Embedded embedded       `bson:",inline"`
	Extra    map[string]any `bson:",inline"`
}

type embedded struct {
	Flag bool `bson:"flag"`
}

func TestStructRoundTrip(t *testing.T) {
	price, _ := ParseDecimal128("9.99")
	in := record{
		Name: "ada", Age: 36, When: time.UnixMilli(1700000000123).UTC(),
		Ptr: &inner{N: 2}, Inner: inner{N: 3}, Skipped: "no", Untagged: 1.5,
		Price: price, Embedded: embedded{Flag: true}, Extra: map[string]any{"zz": "extra"},
	}
	b, err := Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	raw := Raw(b)
	if raw.Lookup("_id").Type != 0 {
		t.Error("omitempty _id was written")
	}
	if raw.Lookup("age").Type != TypeInt32 {
		t.Error("minsize age was not int32")
	}
	if raw.Lookup("untagged").Type != TypeDouble || raw.Lookup("flag").Type != TypeBoolean || raw.Lookup("zz").Type != TypeString {
		t.Errorf("field names: %s", raw)
	}
	var out record
	if err := Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	in.Skipped = ""
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("got  %+v\nwant %+v", out, in)
	}
}

func TestUnmarshalIntoMapNestsM(t *testing.T) {
	b, _ := Marshal(D{{"a", D{{"b", int64(1)}}}, {"c", A{D{{"d", true}}}}})
	var m M
	if err := Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	if _, ok := m["a"].(M); !ok {
		t.Fatalf("nested document is %T", m["a"])
	}
	if _, ok := m["c"].(A)[0].(M); !ok {
		t.Fatalf("document in array is %T", m["c"].(A)[0])
	}
}

func TestUnmarshalOverflow(t *testing.T) {
	b, _ := Marshal(D{{"n", int64(1000)}})
	var out struct {
		N int8 `bson:"n"`
	}
	var de *DecodeError
	if err := Unmarshal(b, &out); !errors.As(err, &de) {
		t.Fatalf("err = %v, want a DecodeError", err)
	}
}

func TestMarshalRefuses(t *testing.T) {
	if _, err := Marshal(42); !errors.Is(err, ErrNotDocument) {
		t.Errorf("Marshal(42) = %v", err)
	}
	if _, err := Marshal(D{{"a\x00b", 1}}); err == nil {
		t.Error("a key with a NUL was written")
	}
	if _, err := Marshal(M{"u": uint64(math.MaxUint64)}); err == nil {
		t.Error("an overflowing uint64 was written")
	}
	if _, err := Marshal(M{"s": "\xff"}); err == nil {
		t.Error("invalid UTF-8 was written")
	}
}

func TestCorruptDocuments(t *testing.T) {
	good, _ := Marshal(D{{"a", "b"}, {"c", D{{"d", int32(1)}}}})
	for i := range len(good) {
		for _, c := range []byte{0, 0xff, 0x7f} {
			b := bytes.Clone(good)
			b[i] = c
			var d D
			_ = Raw(b).Validate()
			_ = Unmarshal(b, &d)
		}
	}
	for n := range len(good) {
		var d D
		if err := Unmarshal(good[:n], &d); err == nil {
			t.Errorf("a document cut to %d bytes decoded", n)
		}
	}
}

func TestDeepNestingRefused(t *testing.T) {
	var v any = D{}
	for range maxDepth + 5 {
		v = D{{"a", v}}
	}
	if _, err := Marshal(v); err == nil {
		t.Fatal("marshalled a document nested past the limit")
	}
}

func TestExtJSON(t *testing.T) {
	id, _ := ObjectIDFromHex("5f1d2a3b4c5d6e7f80910a1b")
	doc := D{{"_id", id}, {"n", int32(1)}, {"l", int64(2)}, {"f", 1.0}, {"d", DateTime(0)}, {"s", "x\"y"}}
	relaxed, err := MarshalExtJSON(doc, false)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"_id":{"$oid":"5f1d2a3b4c5d6e7f80910a1b"},"n":1,"l":2,"f":1.0,"d":{"$date":"1970-01-01T00:00:00Z"},"s":"x\"y"}`
	if string(relaxed) != want {
		t.Errorf("relaxed:\n got %s\nwant %s", relaxed, want)
	}
	canonical, _ := MarshalExtJSON(doc, true)
	want = `{"_id":{"$oid":"5f1d2a3b4c5d6e7f80910a1b"},"n":{"$numberInt":"1"},"l":{"$numberLong":"2"},"f":{"$numberDouble":"1.0"},"d":{"$date":{"$numberLong":"0"}},"s":"x\"y"}`
	if string(canonical) != want {
		t.Errorf("canonical:\n got %s\nwant %s", canonical, want)
	}
}

func TestObjectID(t *testing.T) {
	a, b := NewObjectID(), NewObjectID()
	if a == b {
		t.Fatal("two ObjectIDs are equal")
	}
	parsed, err := ObjectIDFromHex(a.Hex())
	if err != nil || parsed != a {
		t.Fatalf("hex round trip: %v", err)
	}
	if _, err := ObjectIDFromHex("zz"); err == nil {
		t.Fatal("parsed a bad hex id")
	}
	if d := time.Since(a.Timestamp()); d < 0 || d > time.Minute {
		t.Fatalf("timestamp off by %v", d)
	}
}

func FuzzUnmarshal(f *testing.F) {
	seed, _ := Marshal(D{{"a", "b"}, {"c", A{int32(1), D{{"x", 1.5}}}}, {"r", Regex{"a", "i"}}, {"w", CodeWithScope{"x", D{}}}})
	f.Add(seed)
	f.Add([]byte{5, 0, 0, 0, 0})
	typed, _ := Marshal(D{{"a", "x"}, {"n", A{int64(1), int32(2)}}, {"s", A{D{{"a", "y"}, {"g", A{A{int32(1)}}}}}},
		{"p", D{{"m", D{{"k", 1.5}}}}}, {"f", A{"u", "v"}}, {"t", DateTime(0)}, {"id", NewObjectID()}, {"extra", true}})
	f.Add(typed)
	f.Fuzz(func(t *testing.T, b []byte) {
		var d D
		errD := Unmarshal(b, &d)
		errV := Raw(b).Validate()
		if errV == nil && errD == nil {
			// What decodes and validates re-encodes to a valid document.
			out, err := Marshal(d)
			if err != nil {
				return // e.g. invalid UTF-8 the server would refuse too
			}
			if err := Raw(out).Validate(); err != nil {
				t.Fatalf("re-encoded document is invalid: %v", err)
			}
		}
		_ = Raw(b).String()
		var m map[string]any
		_ = Unmarshal(b, &m)
		// Into typed fields, slices, nested structs, maps and arrays, decoded
		// twice into the same value.
		var o fuzzTarget
		_ = Unmarshal(b, &o)
		_ = Unmarshal(b, &o)
		_ = Raw(b).Lookup("a", "0")
	})
}

type fuzzTarget struct {
	A    string             `bson:"a"`
	C    []any              `bson:"c"`
	N    []int64            `bson:"n"`
	S    []fuzzTarget       `bson:"s"`
	P    *fuzzTarget        `bson:"p"`
	M    map[string]float64 `bson:"m"`
	G    [][]int32          `bson:"g"`
	F    [2]string          `bson:"f"`
	T    time.Time          `bson:"t"`
	ID   ObjectID           `bson:"id"`
	Rest map[string]any     `bson:",inline"`
}
