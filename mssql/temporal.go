// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"sync/atomic"
	"time"
)

// Days from 0001-01-01, where date, datetime2 and datetimeoffset count from,
// to 1970-01-01 and to 1900-01-01, where datetime and smalldatetime count from.
const (
	unixDays = 719162
	days1900 = 693595
)

// at is the instant days and nanoseconds after 0001-01-01 midnight in loc:
// wall time in loc, or UTC for a value that is UTC.
func at(days int64, nanos int64, loc *time.Location) time.Time {
	if loc == time.UTC {
		return time.Unix((days-unixDays)*86400+nanos/1e9, nanos%1e9).UTC()
	}
	return time.Date(1, 1, 1+int(days), 0, 0, 0, int(nanos), loc)
}

// timeOfDay reads a time's value: the first n bytes of v, little-endian, in
// units of 10^-scale seconds; n follows from the scale.
func timeOfDay(v []byte, scale byte) (nanos int64, size int, ok bool) {
	size = timeSize(scale)
	if len(v) < size || scale > 7 {
		return 0, 0, false
	}
	var u uint64
	for i := size - 1; i >= 0; i-- {
		u = u<<8 | uint64(v[i])
	}
	return int64(u) * int64(timeUnit[scale]), size, true
}

func timeSize(scale byte) int {
	switch {
	case scale <= 2:
		return 3
	case scale <= 4:
		return 4
	}
	return 5
}

var timeUnit = [8]int64{1e9, 1e8, 1e7, 1e6, 1e5, 1e4, 1e3, 1e2}

func days3(v []byte) int64 { return int64(v[0]) | int64(v[1])<<8 | int64(v[2])<<16 }

// decodeTime reads a value of one of the date and time types.
func decodeTime(col *Column, v []byte, loc *time.Location) (time.Time, bool) {
	switch col.kind {
	case kindDateTime:
		switch len(v) {
		case 4:
			days := int64(binary.LittleEndian.Uint16(v))
			minutes := int64(binary.LittleEndian.Uint16(v[2:]))
			return at(days1900+days, minutes*60e9, loc), true
		case 8:
			days := int64(int32(binary.LittleEndian.Uint32(v)))
			ticks := int64(binary.LittleEndian.Uint32(v[4:]))
			// A tick is 1/300 of a second, rounded to the millisecond as
			// SQL Server displays it.
			ms := (ticks*10 + 1) / 3
			return at(days1900+days, ms*1e6, loc), true
		}
	case kindDate:
		if len(v) == 3 {
			return at(days3(v), 0, loc), true
		}
	case kindTime:
		if nanos, size, ok := timeOfDay(v, col.Scale); ok && size == len(v) {
			return at(0, nanos, loc), true
		}
	case kindDateTime2:
		if nanos, size, ok := timeOfDay(v, col.Scale); ok && len(v) == size+3 {
			return at(days3(v[size:]), nanos, loc), true
		}
	case kindDateTimeOffset:
		if nanos, size, ok := timeOfDay(v, col.Scale); ok && len(v) == size+5 {
			utc := at(days3(v[size:]), nanos, time.UTC)
			offset := int(int16(binary.LittleEndian.Uint16(v[size+3:])))
			return utc.In(fixedZone(offset)), true
		}
	}
	return time.Time{}, false
}

// zones are the zones of datetimeoffset values, by offset in minutes, made
// once each.
var zones [28*60 + 1]atomic.Pointer[time.Location]

func fixedZone(minutes int) *time.Location {
	i := minutes + 14*60
	if i < 0 || i >= len(zones) {
		return time.FixedZone("", minutes*60)
	}
	if z := zones[i].Load(); z != nil {
		return z
	}
	z := time.FixedZone("", minutes*60)
	zones[i].Store(z)
	return z
}

// appendDateTime2 appends t as a datetime2(7) value, wall time in loc: five
// bytes of 100ns since midnight, then three of days since 0001-01-01.
func appendDateTime2(b []byte, t time.Time, loc *time.Location) []byte {
	days, ticks := wall(t, loc)
	b = append(b, byte(ticks), byte(ticks>>8), byte(ticks>>16), byte(ticks>>24), byte(ticks>>32))
	return append(b, byte(days), byte(days>>8), byte(days>>16))
}

// wall is t's date, as days since 0001-01-01, and its time of day in 100ns,
// in loc.
func wall(t time.Time, loc *time.Location) (days, ticks int64) {
	t = t.In(loc)
	_, offset := t.Zone()
	secs := t.Unix() + int64(offset)
	day := secs / 86400
	if secs%86400 < 0 {
		day--
	}
	return day + unixDays, (secs-day*86400)*1e7 + int64(t.Nanosecond()/100)
}
