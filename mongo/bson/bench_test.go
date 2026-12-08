// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"errors"
	"testing"
	"time"
)

type benchOrder struct {
	ID      ObjectID          `bson:"_id"`
	Number  int64             `bson:"number"`
	Name    string            `bson:"name"`
	Amount  float64           `bson:"amount"`
	Paid    bool              `bson:"paid"`
	Created time.Time         `bson:"created"`
	Tags    []string          `bson:"tags"`
	Lines   []benchOrderLine  `bson:"lines"`
	Meta    map[string]string `bson:"meta"`
}

type benchOrderLine struct {
	SKU   string  `bson:"sku"`
	Qty   int32   `bson:"qty"`
	Price float64 `bson:"price"`
}

func benchOrderDoc(b *testing.B) []byte {
	data, err := Marshal(benchOrder{
		ID: NewObjectID(), Number: 123456, Name: "customer-123456", Amount: 99.5, Paid: true,
		Created: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		Tags:    []string{"a", "bb", "ccc"},
		Lines:   []benchOrderLine{{"sku-1", 2, 9.5}, {"sku-2", 1, 80.5}},
		Meta:    map[string]string{"source": "web"},
	})
	if err != nil {
		b.Fatal(err)
	}
	return data
}

func BenchmarkUnmarshalStruct(b *testing.B) {
	data := benchOrderDoc(b)
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		var o benchOrder
		if err := Unmarshal(data, &o); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUnmarshalD(b *testing.B) {
	data := benchOrderDoc(b)
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		var d D
		if err := Unmarshal(data, &d); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMarshalStruct(b *testing.B) {
	o := benchOrder{
		ID: NewObjectID(), Number: 123456, Name: "customer-123456", Amount: 99.5, Paid: true,
		Created: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		Tags:    []string{"a", "bb", "ccc"},
		Lines:   []benchOrderLine{{"sku-1", 2, 9.5}, {"sku-2", 1, 80.5}},
		Meta:    map[string]string{"source": "web"},
	}
	b.ReportAllocs()
	var buf []byte
	for b.Loop() {
		var err error
		buf, err = AppendDocument(buf[:0], o)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// Decoding again into the same value gives it a fresh array, never the one
// it had, which the caller may still hold; an empty array decodes as empty,
// not nil.
func TestUnmarshalSliceIsFreshAndEmptyIsNotNil(t *testing.T) {
	type doc struct {
		Tags  []string         `bson:"tags"`
		Lines []benchOrderLine `bson:"lines"`
	}
	first, _ := Marshal(doc{Tags: []string{"a", "b"}, Lines: []benchOrderLine{{SKU: "x"}}})
	second, _ := Marshal(doc{Tags: []string{"c", "d"}, Lines: []benchOrderLine{{SKU: "y"}}})
	var d doc
	if err := Unmarshal(first, &d); err != nil {
		t.Fatal(err)
	}
	kept, keptLines := d.Tags, d.Lines
	if err := Unmarshal(second, &d); err != nil {
		t.Fatal(err)
	}
	if kept[0] != "a" || keptLines[0].SKU != "x" || d.Tags[0] != "c" || d.Lines[0].SKU != "y" {
		t.Errorf("kept %v %v, now %v %v", kept, keptLines, d.Tags, d.Lines)
	}
	empty, _ := Marshal(D{{Key: "tags", Value: A{}}})
	if err := Unmarshal(empty, &d); err != nil {
		t.Fatal(err)
	}
	if d.Tags == nil || len(d.Tags) != 0 {
		t.Errorf("empty array: %#v", d.Tags)
	}
}

// An error names the field, and an element's index after it.
func TestUnmarshalErrorNamesTheElement(t *testing.T) {
	data, _ := Marshal(D{{Key: "nums", Value: A{int32(1), "two"}}})
	var v struct {
		Nums []int `bson:"nums"`
	}
	err := Unmarshal(data, &v)
	var de *DecodeError
	if !errors.As(err, &de) || de.Key != "nums.1" {
		t.Errorf("%v", err)
	}
	data, _ = Marshal(D{{Key: "grid", Value: A{A{int32(1)}, A{int32(2), "x"}}}})
	var g struct {
		Grid [][]int `bson:"grid"`
	}
	if err := Unmarshal(data, &g); !errors.As(err, &de) || de.Key != "grid.1.1" {
		t.Errorf("%v", err)
	}
}
