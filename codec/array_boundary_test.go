// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"encoding/binary"
	"errors"
	"testing"
)

// A nested slice with a nil or non-slice element where a row belongs used to
// panic the binary encoder: it asked a zero reflect.Value for its length.
func TestEncodeArrayRefusesAMissingRow(t *testing.T) {
	t.Parallel()
	var missing *[]int64
	for name, value := range map[string]any{
		"nil interface row": []any{[]int64{1, 2}, nil},
		"nil pointer row":   []any{[]int64{1, 2}, missing},
		"scalar row":        []any{[]int64{1, 2}, int64(3)},
		"ragged":            [][]int64{{1, 2}, {3}},
	} {
		_, _, _, err := Encode(nil, int8Array, value)
		if !errors.Is(err, errRagged) {
			t.Errorf("%s: Encode = %v, want errRagged", name, err)
		}
	}
}

// int8Array is the OID of int8[].
const int8Array uint32 = 1016

func binaryArrayHeader(dims ...uint32) []byte {
	b := binary.BigEndian.AppendUint32(nil, uint32(len(dims)))
	b = binary.BigEndian.AppendUint32(b, 0)
	b = binary.BigEndian.AppendUint32(b, Int8)
	for _, d := range dims {
		b = binary.BigEndian.AppendUint32(b, d)
		b = binary.BigEndian.AppendUint32(b, 1)
	}
	return b
}

// The product of an array's dimensions was taken without a bound: sizes
// whose product overflowed made a negative or a zero count of elements, and
// a zero among them let a reply of no elements have the scanner make one
// empty slice for each combination of the others, millions of them.
func TestScanArrayRefusesImpossibleDimensions(t *testing.T) {
	t.Parallel()
	pad := func(header []byte, size int) []byte { return append(header, make([]byte, size-len(header))...) }
	overflowing := pad(binaryArrayHeader(4096, 4096, 4096, 4096, 4096, 4096), 8192)
	var text string
	if err := Scan(int8Array, 1, overflowing, &text); err == nil {
		t.Errorf("overflowing product: scanned as %.40q", text)
	}
	var any_ any
	if err := Scan(int8Array, 1, overflowing, &any_); err == nil {
		t.Errorf("overflowing product: scanned as %T", any_)
	}
	zero := pad(binaryArrayHeader(2000, 2000, 0), 4096)
	var dst [][][]int64
	if err := Scan(int8Array, 1, zero, &dst); err == nil {
		t.Errorf("zero dimension: scanned into %d rows", len(dst))
	}
}
