// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"encoding/binary"
	"errors"
	"testing"
	"time"
)

// A timestamp in PostgreSQL's last thirty years, 294247 to 294276 AD, used
// to come back as a time some 290,000 years before Christ: the microseconds
// were moved to the Unix epoch in one int64 sum, which overflowed. The
// server's whole range must come back as the server wrote it.
func TestTimestampDecodesTheServersWholeRange(t *testing.T) {
	tests := []struct {
		name   string
		micros int64
		want   time.Time
	}{
		{"last microsecond", 9223371331199999999, time.Date(294276, 12, 31, 23, 59, 59, 999999000, time.UTC)},
		{"294247", 9222424560000000000, time.Date(294247, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"first microsecond", -211813488000000000, time.Date(-4713, 11, 24, 0, 0, 0, 0, time.UTC)},
		{"just before 2000", -1, time.Date(1999, 12, 31, 23, 59, 59, 999999000, time.UTC)},
	}
	for _, tt := range tests {
		src := binary.BigEndian.AppendUint64(nil, uint64(tt.micros))
		for _, oid := range []uint32{Timestamp, Timestamptz} {
			var got time.Time
			if err := Scan(oid, 1, src, &got); err != nil {
				t.Errorf("%s (oid %d): Scan() error = %v", tt.name, oid, err)
				continue
			}
			if !got.Equal(tt.want) {
				t.Errorf("%s (oid %d): Scan() = %v, want %v", tt.name, oid, got.UTC(), tt.want)
			}
		}
	}
}

// A time.Time outside what PostgreSQL can hold used to be sent anyway, its
// microseconds or days wrapped around: the year -292277 was stored as 292277
// AD, and 5874898 as 29357 AD, with no error from either side. It is refused
// before anything is sent, as an out-of-range integer is.
func TestTimeOutsidePostgreSQLsRangeIsRefused(t *testing.T) {
	tests := []struct {
		name string
		oid  uint32
		at   time.Time
	}{
		{"timestamptz year -292277", Timestamptz, time.Date(-292277, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"timestamptz year 5874898", Timestamptz, time.Date(5874898, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"timestamptz after 294276", Timestamptz, time.Date(294277, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"timestamp before 4714 BC", Timestamp, time.Date(-4713, 11, 23, 23, 59, 59, 0, time.UTC)},
		{"timestamp year 9000000", Timestamp, time.Date(9000000, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"date after 5874897", Date, time.Date(5874898, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"date that wraps int32", Date, time.Date(11759000, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"date before 4714 BC", Date, time.Date(-4713, 11, 23, 0, 0, 0, 0, time.UTC)},
	}
	for _, tt := range tests {
		_, _, _, err := Encode(nil, tt.oid, tt.at)
		if !errors.Is(err, ErrOverflow) {
			t.Errorf("%s: Encode() error = %v, want ErrOverflow", tt.name, err)
		}
	}
}

// The edges of PostgreSQL's range are still sent, and come back unchanged.
func TestTimeAtPostgreSQLsEdgesRoundTrips(t *testing.T) {
	tests := []struct {
		oid uint32
		at  time.Time
	}{
		{Timestamptz, time.Date(294276, 12, 31, 23, 59, 59, 999999000, time.UTC)},
		{Timestamptz, time.Date(-4713, 11, 24, 0, 0, 0, 0, time.UTC)},
		{Timestamp, time.Date(294276, 12, 31, 23, 59, 59, 999999000, time.UTC)},
		{Date, time.Date(5874897, 12, 31, 0, 0, 0, 0, time.UTC)},
		{Date, time.Date(-4713, 11, 24, 0, 0, 0, 0, time.UTC)},
	}
	for _, tt := range tests {
		src, format, _, err := Encode(nil, tt.oid, tt.at)
		if err != nil {
			t.Errorf("Encode(%d, %v) error = %v", tt.oid, tt.at, err)
			continue
		}
		var got time.Time
		if err := Scan(tt.oid, format, src, &got); err != nil || !got.Equal(tt.at) {
			t.Errorf("round trip of %v as %d = %v, %v", tt.at, tt.oid, got.UTC(), err)
		}
	}
}
