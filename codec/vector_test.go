// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"errors"
	"math"
	"slices"
	"testing"
)

func TestVectorText(t *testing.T) {
	out, null, err := Vector{1, 2.5, -3, 1e-7}.encodeColumn(nil, 0)
	if err != nil || null || string(out) != "[1,2.5,-3,1e-07]" {
		t.Fatalf("encode = %q, %v, %v", out, null, err)
	}
	var v Vector
	if err := v.scanColumn(0, 0, []byte("[1, 2.5,-3,1e-07]")); err != nil || !slices.Equal(v, Vector{1, 2.5, -3, 1e-7}) {
		t.Fatalf("scan = %v, %v", v, err)
	}
	if err := v.scanColumn(0, 0, nil); err != nil || v != nil {
		t.Fatalf("NULL = %v, %v", v, err)
	}
	for _, bad := range []string{"", "[", "1,2", "[1,]", "[,1]", "[a]", "[1;2]", "[1e99]"} {
		if err := v.scanColumn(0, 0, []byte(bad)); err == nil {
			t.Errorf("%q read as %v", bad, v)
		}
	}
	if err := v.scanColumn(0, 1, []byte{0, 1}); err == nil {
		t.Error("binary was read")
	}
	if _, null, _ := Vector(nil).encodeColumn(nil, 0); !null {
		t.Error("nil vector is not NULL")
	}
	for _, bad := range []Vector{{}, {float32(math.NaN())}, {1, float32(math.Inf(1))}} {
		if out, _, err := bad.encodeColumn([]byte("x"), 0); !errors.Is(err, ErrVectorValue) || string(out) != "x" {
			t.Errorf("%v = %q, %v", bad, out, err)
		}
	}
	var h HalfVector
	if err := h.scanColumn(0, 0, []byte("[0.5,-1]")); err != nil || !slices.Equal(h, HalfVector{0.5, -1}) {
		t.Fatalf("halfvec = %v, %v", h, err)
	}
}

func TestVectorScanReuses(t *testing.T) {
	v := make(Vector, 0, 8)
	src := []byte("[1,2,3,4]")
	allocs := testing.AllocsPerRun(100, func() {
		if err := v.scanColumn(0, 0, src); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Errorf("scanning into a vector with room allocates %v times", allocs)
	}
	buf := make([]byte, 0, 64)
	allocs = testing.AllocsPerRun(100, func() {
		buf, _, _ = v.encodeColumn(buf[:0], 0)
	})
	if allocs != 0 {
		t.Errorf("encoding allocates %v times", allocs)
	}
}

func TestSparseVectorText(t *testing.T) {
	s := NewSparseVector([]float32{1.5, 0, 2, 0, 0})
	out, null, err := s.encodeColumn(nil, 0)
	if err != nil || null || string(out) != "{1:1.5,3:2}/5" {
		t.Fatalf("encode = %q, %v, %v", out, null, err)
	}
	var back SparseVector
	if err := back.scanColumn(0, 0, out); err != nil || back.Dim != 5 || !slices.Equal(back.Indices, []int32{0, 2}) || !slices.Equal(back.Values, []float32{1.5, 2}) {
		t.Fatalf("scan = %+v, %v", back, err)
	}
	if !slices.Equal(back.Dense(), []float32{1.5, 0, 2, 0, 0}) {
		t.Errorf("dense = %v", back.Dense())
	}
	if err := back.scanColumn(0, 0, []byte("{}/3")); err != nil || back.Dim != 3 || len(back.Indices) != 0 {
		t.Errorf("empty = %+v, %v", back, err)
	}
	for _, bad := range []string{"", "{}", "{1:1}/0", "{0:1}/3", "{4:1}/3", "{2:1,1:1}/3", "{1:1,1:2}/3", "{1}/3", "{1:x}/3", "1:1/3", "{1:1}/x"} {
		if err := back.scanColumn(0, 0, []byte(bad)); err == nil {
			t.Errorf("%q read as %+v", bad, back)
		}
	}
	for _, bad := range []SparseVector{
		{Dim: -1},
		{Dim: 3, Indices: []int32{0}},
		{Dim: 3, Indices: []int32{3}, Values: []float32{1}},
		{Dim: 3, Indices: []int32{1, 1}, Values: []float32{1, 1}},
		{Dim: 3, Indices: []int32{0}, Values: []float32{float32(math.NaN())}},
	} {
		if out, _, err := bad.encodeColumn([]byte("x"), 0); !errors.Is(err, ErrVectorValue) || string(out) != "x" {
			t.Errorf("%+v = %q, %v", bad, out, err)
		}
	}
	if _, null, _ := (SparseVector{}).encodeColumn(nil, 0); !null {
		t.Error("zero sparsevec is not NULL")
	}
}

func FuzzVector(f *testing.F) {
	for _, seed := range []string{"[1,2,3]", "{1:1.5,3:2}/5", "[", "{}/1"} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, src []byte) {
		var v Vector
		if v.scanColumn(0, 0, src) == nil && len(v) > 0 {
			out, _, err := v.encodeColumn(nil, 0)
			var again Vector
			if err == nil {
				if err := again.scanColumn(0, 0, out); err != nil || !slices.Equal(v, again) {
					t.Fatalf("%q -> %q -> %v, %v", src, out, again, err)
				}
			}
		}
		var s SparseVector
		if s.scanColumn(0, 0, src) == nil {
			out, _, err := s.encodeColumn(nil, 0)
			if err == nil {
				var again SparseVector
				if err := again.scanColumn(0, 0, out); err != nil || again.Dim != s.Dim || !slices.Equal(again.Values, s.Values) {
					t.Fatalf("%q -> %q -> %+v, %v", src, out, again, err)
				}
			}
		}
	})
}
