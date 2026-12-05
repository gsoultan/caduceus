// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package protowire

import (
	"bytes"
	"slices"
	"strings"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	var e Encoder
	e.Uvarint(1, 300)
	e.Int64(2, -1)
	e.String(3, "héllo")
	e.Double(4, 1.5)
	e.Float(5, -2.25)
	e.Bool(6, true)
	e.PackedFloats(7, []float32{1, 2, 3})
	e.PackedUvarints(8, []uint64{1, 300, 1 << 40})
	long := strings.Repeat("x", 200)
	e.Message(9, func(e *Encoder) {
		e.String(1, long)
		e.Message(2, func(e *Encoder) { e.Uvarint(1, 7) })
	})
	e.Message(10, func(e *Encoder) {})
	var got []Field
	if err := Each(e.Buf, func(f Field) error { got = append(got, f); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 10 || got[0].Varint != 300 || got[1].Int64() != -1 || got[2].String() != "héllo" || got[3].Double() != 1.5 || got[4].Float() != -2.25 || !got[5].Bool() {
		t.Fatalf("fields = %+v", got)
	}
	floats, err := got[6].Floats(nil)
	if err != nil || !slices.Equal(floats, []float32{1, 2, 3}) {
		t.Errorf("floats = %v, %v", floats, err)
	}
	ints, err := got[7].Uvarints(nil)
	if err != nil || !slices.Equal(ints, []uint64{1, 300, 1 << 40}) {
		t.Errorf("uvarints = %v, %v", ints, err)
	}
	var inner []Field
	Each(got[8].Bytes, func(f Field) error { inner = append(inner, f); return nil })
	if len(inner) != 2 || inner[0].String() != long {
		t.Errorf("nested = %+v", inner)
	}
	if len(got[9].Bytes) != 0 {
		t.Errorf("empty message = % x", got[9].Bytes)
	}
}

func TestMalformed(t *testing.T) {
	for _, b := range [][]byte{{0x08}, {0x0A, 5, 1}, {0x09, 1, 2}, {0x0D, 1}, {0x0B}, {0x00, 1}, {0x80}} {
		if err := Each(b, func(Field) error { return nil }); err == nil {
			t.Errorf("% x accepted", b)
		}
	}
	if _, err := (Field{Wire: Bytes, Bytes: []byte{1, 2, 3}}).Floats(nil); err == nil {
		t.Error("3 bytes of floats accepted")
	}
	if _, err := (Field{Wire: Bytes, Bytes: []byte{0x80}}).Uvarints(nil); err == nil {
		t.Error("a cut varint accepted")
	}
}

func FuzzEach(f *testing.F) {
	f.Add([]byte{0x08, 0x96, 0x01, 0x12, 0x02, 'h', 'i'})
	f.Fuzz(func(t *testing.T, b []byte) {
		var e Encoder
		err := Each(b, func(fl Field) error {
			switch fl.Wire {
			case Varint:
				e.Uvarint(fl.Num, fl.Varint)
			case Bytes:
				e.BytesField(fl.Num, fl.Bytes)
			case Fixed64:
				e.Double(fl.Num, fl.Double())
			case Fixed32:
				e.Float(fl.Num, fl.Float())
			}
			return nil
		})
		if err == nil && len(e.Buf) > len(b) {
			t.Fatalf("% x re-encoded longer: % x", b, e.Buf)
		}
		_ = bytes.Equal
	})
}

func TestPackedRoundTrip(t *testing.T) {
	var e Encoder
	e.PackedDoubles(1, []float64{0.5, -2})
	e.PackedInt64s(2, []int64{-1, 300})
	e.PackedBools(3, []bool{true, false})
	var doubles []float64
	var ints, bools []uint64
	err := Each(e.Buf, func(f Field) error {
		var err error
		switch f.Num {
		case 1:
			doubles, err = f.Doubles(doubles)
		case 2:
			ints, err = f.Uvarints(ints)
		case 3:
			bools, err = f.Uvarints(bools)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(doubles) != 2 || doubles[1] != -2 || len(ints) != 2 || int64(ints[0]) != -1 || ints[1] != 300 || len(bools) != 2 || bools[0] != 1 || bools[1] != 0 {
		t.Errorf("%v %v %v", doubles, ints, bools)
	}
	if _, err := (Field{Wire: Bytes, Bytes: make([]byte, 7)}).Doubles(nil); err != ErrMalformed {
		t.Errorf("7 bytes of doubles: %v", err)
	}
}
