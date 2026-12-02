// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"
	"time"
)

// Each of these used to read differently from what PostgreSQL prints, or not
// at all: 29 February of a leap year BC came out as 1 March and could not be
// parsed back, 24:00:00 came out as 00:00:00, a float8 of eight digits and a
// widened float4 in a form PostgreSQL never prints, and an interval past 292
// years wrapped to a wrong Duration.
func TestCodecMatchesPostgres(t *testing.T) {
	t.Parallel()
	be64 := func(n int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(n)) }
	be32 := func(n uint32) []byte { return binary.BigEndian.AppendUint32(nil, n) }
	// 2000-01-01 to 5 BC, year -4, 29 February.
	leapBC := time.Date(-4, 2, 29, 0, 0, 0, 0, time.UTC)
	days := int32((leapBC.Unix() - time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).Unix()) / 86400)
	for _, tt := range []struct {
		name string
		oid  uint32
		src  []byte
		want string
	}{
		{"leap day BC", Date, be32(uint32(days)), "0005-02-29 BC"},
		{"end of day", Time, be64(24 * 60 * 60 * 1_000_000), "24:00:00"},
		{"float8 1e7", Float8, be64(int64(math.Float64bits(1e7))), "10000000"},
		{"float8 1e14", Float8, be64(int64(math.Float64bits(1e14))), "100000000000000"},
		{"float8 1e15", Float8, be64(int64(math.Float64bits(1e15))), "1e+15"},
		{"float8 1e-5", Float8, be64(int64(math.Float64bits(1e-5))), "1e-05"},
		{"float4 0.1", Float4, be32(math.Float32bits(0.1)), "0.1"},
		{"float4 1e5", Float4, be32(math.Float32bits(1e5)), "100000"},
		{"float4 1234567", Float4, be32(math.Float32bits(1234567)), "1.234567e+06"},
	} {
		var got string
		if err := Scan(tt.oid, 1, tt.src, &got); err != nil || got != tt.want {
			t.Errorf("%s: %q, %v; want %q", tt.name, got, err, tt.want)
		}
	}
	for _, text := range []string{"0005-02-29 12:30:00 BC"} {
		var got time.Time
		if err := Scan(Timestamp, 0, []byte(text), &got); err != nil || got.Year() != -4 || got.Month() != 2 || got.Day() != 29 {
			t.Errorf("%s: %v, %v", text, got, err)
		}
	}
	var got time.Time
	if err := Scan(Date, 0, []byte("0005-02-29 BC"), &got); err != nil || got.Year() != -4 || got.Day() != 29 {
		t.Errorf("date BC: %v, %v", got, err)
	}

	long := binary.BigEndian.AppendUint64(nil, 0)
	long = binary.BigEndian.AppendUint32(long, 200_000) // days: 547 years
	long = binary.BigEndian.AppendUint32(long, 0)
	var d time.Duration
	if err := Scan(Interval, 1, long, &d); !errors.Is(err, errDuration) {
		t.Errorf("an interval of 547 years scanned as %v, %v", d, err)
	}
}
