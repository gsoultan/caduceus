// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"reflect"
	"testing"
)

// SplitArray hands an array column's elements back undecoded, so a caller with
// its own rule for an element type (numeric as an exact decimal, interval in
// the server's text) applies it per element, instead of taking the text of the
// whole array for a type Natural does not decode.
func TestSplitArray(t *testing.T) {
	t.Parallel()

	binary := []byte{
		0, 0, 0, 1, // one dimension
		0, 0, 0, 0, // no NULL bitmap flag needed by the reader
		0, 0, 0, 23, // int4
		0, 0, 0, 2, 0, 0, 0, 1, // two elements, lower bound 1
		0, 0, 0, 4, 0, 0, 0, 7,
		0xff, 0xff, 0xff, 0xff, // NULL
	}
	tests := []struct {
		name   string
		format int16
		src    string
		want   Array
	}{
		{"text numeric", 0, `{1.5,NULL,"-2"}`, Array{Dims: []int{3}, Elements: [][]byte{[]byte("1.5"), nil, []byte("-2")}}},
		{"text two dims", 0, `{{a,b},{"c,d",e}}`, Array{Dims: []int{2, 2}, Elements: [][]byte{[]byte("a"), []byte("b"), []byte("c,d"), []byte("e")}}},
		{"text with bounds", 0, `[0:1]={x,y}`, Array{Dims: []int{2}, Elements: [][]byte{[]byte("x"), []byte("y")}}},
		{"text empty", 0, `{}`, Array{}},
		{"binary", 1, string(binary), Array{Dims: []int{2}, Elements: [][]byte{{0, 0, 0, 7}, nil}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := SplitArray(tt.format, []byte(tt.src))
			if err != nil {
				t.Fatalf("SplitArray: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("SplitArray = %#v, want %#v", got, tt.want)
			}
		})
	}
}

// A literal that is not one is an error, never a panic: an empty column value
// used to index src[0].
func TestSplitArrayRefusesMalformed(t *testing.T) {
	t.Parallel()

	for _, src := range []string{"", "{1,2", "x", "[0:1]"} {
		if _, err := SplitArray(0, []byte(src)); err == nil {
			t.Errorf("SplitArray(%q) accepted a malformed literal", src)
		}
	}
	if _, err := SplitArray(1, []byte{0, 0}); err == nil {
		t.Error("SplitArray accepted a truncated binary array")
	}
}

// Nest shapes the decoded elements by the array's dimensions, as Natural does.
func TestNest(t *testing.T) {
	t.Parallel()

	got := Nest([]any{1, 2, 3, 4}, []int{2, 2})
	want := []any{[]any{1, 2}, []any{3, 4}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Nest = %#v, want %#v", got, want)
	}
	if got := Nest([]any{}, nil); !reflect.DeepEqual(got, []any{}) {
		t.Fatalf("Nest of nothing = %#v", got)
	}
}
