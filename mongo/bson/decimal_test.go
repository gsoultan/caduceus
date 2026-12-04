// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"encoding/hex"
	"testing"
)

// Vectors from the BSON corpus's decimal128 tests: the bytes, little-endian,
// and the string MongoDB writes for them.
func TestDecimal128Corpus(t *testing.T) {
	for _, tt := range []struct{ bytes, text string }{
		{"00000000000000000000000000004030", "0"},
		{"000000000000000000000000000040B0", "-0"},
		{"01000000000000000000000000004030", "1"},
		{"01000000000000000000000000003A30", "0.001"},
		{"01000000000000000000000000001830", "1E-20"},
		{"0A0000000000000000000000000048B0", "-1.0E+5"},
		{"F2AF967ED05C82DE3297FF6FDE3C4030", "1234567890123456789012345678901234"},
		{"00000000000000000000000000000078", "Infinity"},
		{"000000000000000000000000000000F8", "-Infinity"},
		{"0000000000000000000000000000007C", "NaN"},
		{"01000000000000000000000000000000", "1E-6176"},
		{"0000000000000000000000000000FE5F", "0E+6111"},
		{"01000000000000000000000000003630", "0.00001"},
		{"01000000000000000000000000003030", "1E-8"},
		{"7B000000000000000000000000003A30", "0.123"},
		{"40000000000000000000000000004030", "64"},
		{"00000000000000000000000000003230", "0E-7"},
	} {
		raw, _ := hex.DecodeString(tt.bytes)
		v := RawValue{Type: TypeDecimal128, Data: raw}
		d, _ := v.Decimal128()
		if got := d.String(); got != tt.text {
			t.Errorf("%s: String() = %q, want %q", tt.bytes, got, tt.text)
		}
		parsed, err := ParseDecimal128(tt.text)
		if err != nil {
			t.Errorf("Parse(%q): %v", tt.text, err)
			continue
		}
		if parsed != d {
			t.Errorf("Parse(%q) = %x %x, want %x %x", tt.text, parsed.H, parsed.L, d.H, d.L)
		}
	}
}

func TestParseDecimal128Refuses(t *testing.T) {
	for _, s := range []string{"", "abc", "1.2.3", "1e", "12345678901234567890123456789012345", "1E+99999", "--1"} {
		if _, err := ParseDecimal128(s); err == nil {
			t.Errorf("ParseDecimal128(%q) accepted", s)
		}
	}
	// Trailing zeros past 34 digits are dropped exactly.
	if d, err := ParseDecimal128("12345678901234567890123456789012340"); err != nil || d.String() != "1.234567890123456789012345678901234E+34" {
		t.Errorf("got %v %v", d, err)
	}
}
