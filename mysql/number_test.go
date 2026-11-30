// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"math/rand/v2"
	"strconv"
	"testing"
	"time"
)

// TestFastFloat holds the shortcut for plain decimals to strconv's answer, bit
// for bit, so that a DOUBLE read in text is the float the server meant.
func TestFastFloat(t *testing.T) {
	cases := []string{"0", "-0", "1", "1.5", "-123.25", "0.1", "0.3", "999999999999999", "123456789.012345", ".5", "5."}
	r := rand.New(rand.NewPCG(1, 2))
	for range 100000 {
		cases = append(cases, strconv.FormatFloat((r.Float64()-0.5)*1e9, 'f', r.IntN(7), 64))
	}
	for _, s := range cases {
		want, err := strconv.ParseFloat(s, 64)
		if err != nil {
			continue
		}
		got, err := parseFloat([]byte(s), 64)
		if err != nil || got != want {
			t.Fatalf("%q: got %v %v, want %v", s, got, err, want)
		}
	}
	for _, s := range []string{"1e5", "12345678901234567", "abc", "-", "1.2.3"} {
		if _, ok := fastFloat([]byte(s)); ok {
			t.Errorf("%q taken by the shortcut", s)
		}
	}
}

// TestMakeTime holds the shortcut for UTC to time.Date across the calendar,
// leap years and the years before 1970 included.
func TestMakeTime(t *testing.T) {
	for _, year := range []int{1, 4, 100, 1600, 1899, 1900, 1969, 1970, 2000, 2024, 2100, 9999} {
		for month := 1; month <= 12; month++ {
			for _, day := range []int{1, 15, 28, 29, 30, 31} {
				want := time.Date(year, time.Month(month), day, 13, 14, 15, 123000, time.UTC)
				got := makeTime(year, month, day, 13, 14, 15, 123000, time.UTC)
				if got != want {
					t.Fatalf("%d-%d-%d: got %v, want %v", year, month, day, got, want)
				}
			}
		}
	}
}
