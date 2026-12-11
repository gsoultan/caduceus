// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package numtext

import (
	"errors"
	"math"
	"strconv"
	"testing"
)

var samples = []string{
	"", "0", "-0", "+0", "1", "-1", "+1", "42", "123456", "-123456", "007",
	"127", "128", "-128", "-129", "255", "256", "32767", "32768", "-32769",
	"2147483647", "2147483648", "-2147483648", "-2147483649", "4294967295", "4294967296",
	"999999999999999999", "1000000000000000000", "9223372036854775807", "9223372036854775808",
	"-9223372036854775808", "-9223372036854775809", "18446744073709551615", "18446744073709551616",
	"1_000", "0x10", "1e3", "1.5", "-1.5", ".5", "5.", ".", "-", "+", " 1", "1 ", "abc",
	"3.141592653589793", "0.1", "0.30000000000000004", "123456789012345", "1234567890123456",
	"1e308", "1e309", "-1e-400", "NaN", "Inf", "-inf", "1.7976931348623157e308", "4.9e-324",
	"99.5", "-0.0", "000000000000000000001", "0.000000000000000000001",
}

func sameError(a, b error) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Error() == b.Error() && errors.Is(a, errors.Unwrap(b))
}

func check(t *testing.T, s string) {
	t.Helper()
	for _, bits := range []int{0, 8, 16, 32, 64} {
		want, wantErr := strconv.ParseInt(s, 10, bits)
		got, err := ParseInt([]byte(s), bits)
		if got != want || !sameError(err, wantErr) {
			t.Errorf("ParseInt(%q, %d) = %v, %v; strconv: %v, %v", s, bits, got, err, want, wantErr)
		}
		uwant, uwantErr := strconv.ParseUint(s, 10, bits)
		ugot, uerr := ParseUint([]byte(s), bits)
		if ugot != uwant || !sameError(uerr, uwantErr) {
			t.Errorf("ParseUint(%q, %d) = %v, %v; strconv: %v, %v", s, bits, ugot, uerr, uwant, uwantErr)
		}
	}
	for _, bits := range []int{32, 64} {
		want, wantErr := strconv.ParseFloat(s, bits)
		got, err := ParseFloat([]byte(s), bits)
		same := got == want || math.IsNaN(got) && math.IsNaN(want)
		if !same || math.Signbit(got) != math.Signbit(want) || !sameError(err, wantErr) {
			t.Errorf("ParseFloat(%q, %d) = %v, %v; strconv: %v, %v", s, bits, got, err, want, wantErr)
		}
	}
}

func TestMatchesStrconv(t *testing.T) {
	for _, s := range samples {
		check(t, s)
	}
}

func TestErrorsOwnTheirText(t *testing.T) {
	b := []byte("12x")
	_, err := ParseInt(b, 64)
	copy(b, "zzz")
	if err.Error() != `strconv.ParseInt: parsing "12x": invalid syntax` {
		t.Fatal(err)
	}
}

func TestNoAllocations(t *testing.T) {
	i, f := []byte("-1234567"), []byte("-12345.625")
	if n := testing.AllocsPerRun(100, func() {
		_, _ = ParseInt(i, 64)
		_, _ = ParseUint(i[1:], 64)
		_, _ = ParseFloat(f, 64)
		_, _ = ParseFloat([]byte("1.5e300"), 64)
	}); n != 0 {
		t.Fatalf("%v allocations", n)
	}
}

func FuzzMatchesStrconv(f *testing.F) {
	for _, s := range samples {
		f.Add(s)
	}
	f.Fuzz(check)
}
