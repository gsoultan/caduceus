// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"encoding/binary"
	"errors"
	"time"
)

var errTemporal = errors.New("not a date or time the driver can read")

// parseDateTime reads DATE, DATETIME and TIMESTAMP in text:
// YYYY-MM-DD[ HH:MM:SS[.ffffff]]. An all-zero date is the zero time.Time.
func parseDateTime(b []byte, loc *time.Location) (time.Time, error) {
	if len(b) < 10 || b[4] != '-' || b[7] != '-' {
		return time.Time{}, errTemporal
	}
	year, ok1 := digits4(b[0], b[1], b[2], b[3])
	month, ok2 := digits2(b[5], b[6])
	day, ok3 := digits2(b[8], b[9])
	if !ok1 || !ok2 || !ok3 {
		return time.Time{}, errTemporal
	}
	var hour, minute, sec, nsec int
	if len(b) > 10 {
		if len(b) < 19 || b[10] != ' ' || b[13] != ':' || b[16] != ':' {
			return time.Time{}, errTemporal
		}
		var ok4, ok5, ok6 bool
		hour, ok4 = digits2(b[11], b[12])
		minute, ok5 = digits2(b[14], b[15])
		sec, ok6 = digits2(b[17], b[18])
		if !ok4 || !ok5 || !ok6 {
			return time.Time{}, errTemporal
		}
		var err error
		if nsec, err = fraction(b[19:]); err != nil {
			return time.Time{}, err
		}
	}
	return makeTime(year, month, day, hour, minute, sec, nsec, loc), nil
}

// digits2 and digits4 read two and four decimal digits. A byte below '0'
// wraps past 9 when '0' is taken from it, so one comparison checks each.
func digits2(a, b byte) (int, bool) {
	a, b = a-'0', b-'0'
	return int(a)*10 + int(b), a <= 9 && b <= 9
}

func digits4(a, b, c, d byte) (int, bool) {
	a, b, c, d = a-'0', b-'0', c-'0', d-'0'
	return int(a)*1000 + int(b)*100 + int(c)*10 + int(d), a <= 9 && b <= 9 && c <= 9 && d <= 9
}

// makeTime is time.Date, without its normalising, for the usual zone, UTC. An
// all-zero date is the zero time.Time.
func makeTime(year, month, day, hour, minute, sec, nsec int, loc *time.Location) time.Time {
	if year == 0 && month == 0 && day == 0 {
		return time.Time{}
	}
	if loc != time.UTC || year < 0 || month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || sec > 59 {
		return time.Date(year, time.Month(month), day, hour, minute, sec, nsec, loc)
	}
	secs := daysFromCivil(year, month, day)*86400 + int64(hour*3600+minute*60+sec)
	return time.Unix(secs, int64(nsec)).UTC()
}

// daysFromCivil is the number of days from 1970-01-01 to a date of the
// proleptic Gregorian calendar, by Howard Hinnant's algorithm. The year is
// not negative, as no year MySQL sends is, and the month is 1 to 12; that
// lets it run in unsigned arithmetic, whose division by a constant is a
// multiplication, with the year moved on 400 years, a whole number of eras,
// so that January and February of year 0 stay above zero.
func daysFromCivil(year, month, day int) int64 {
	y := uint32(year) + 400
	m := uint32(month)
	if m <= 2 {
		y--
		m += 9
	} else {
		m -= 3
	}
	era := y / 400
	yoe := y - era*400
	doy := (153*m+2)/5 + uint32(day) - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era)*146097 + int64(doe) - 719468 - 146097
}

// fraction reads ".ffffff", or nothing, as nanoseconds.
func fraction(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if b[0] != '.' || len(b) > 10 {
		return 0, errTemporal
	}
	n, ok := digits(b[1:])
	if !ok {
		return 0, errTemporal
	}
	return n * fractionScale[len(b)-1], nil
}

// fractionScale[n] turns n digits of a fraction of a second into nanoseconds.
var fractionScale = [10]int{1e9, 1e8, 1e7, 1e6, 1e5, 1e4, 1e3, 1e2, 1e1, 1}

func digits(b []byte) (int, bool) {
	n := 0
	for _, ch := range b {
		if ch < '0' || ch > '9' {
			return 0, false
		}
		n = n*10 + int(ch-'0')
	}
	return n, true
}

// decodeDateTime reads DATE, DATETIME and TIMESTAMP in binary, b being what
// follows the length byte.
func decodeDateTime(b []byte, loc *time.Location) (time.Time, error) {
	if len(b) == 0 {
		return time.Time{}, nil
	}
	if len(b) != 4 && len(b) != 7 && len(b) != 11 {
		return time.Time{}, errTemporal
	}
	year := int(binary.LittleEndian.Uint16(b))
	month, day := int(b[2]), int(b[3])
	var hour, minute, sec, nsec int
	if len(b) >= 7 {
		hour, minute, sec = int(b[4]), int(b[5]), int(b[6])
	}
	if len(b) == 11 {
		nsec = int(binary.LittleEndian.Uint32(b[7:])) * 1000
	}
	return makeTime(year, month, day, hour, minute, sec, nsec, loc), nil
}

// decodeDuration reads a TIME in binary.
func decodeDuration(b []byte) (time.Duration, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if len(b) != 8 && len(b) != 12 {
		return 0, errTemporal
	}
	d := time.Duration(binary.LittleEndian.Uint32(b[1:]))*24*time.Hour +
		time.Duration(b[5])*time.Hour + time.Duration(b[6])*time.Minute + time.Duration(b[7])*time.Second
	if len(b) == 12 {
		d += time.Duration(binary.LittleEndian.Uint32(b[8:])) * time.Microsecond
	}
	if b[0] == 1 {
		d = -d
	}
	return d, nil
}

// parseDuration reads a TIME in text: [-]H+:MM:SS[.ffffff].
func parseDuration(b []byte) (time.Duration, error) {
	negative := len(b) > 0 && b[0] == '-'
	if negative {
		b = b[1:]
	}
	colon := 0
	for colon < len(b) && b[colon] != ':' {
		colon++
	}
	if colon == 0 || len(b) < colon+6 || b[colon+3] != ':' {
		return 0, errTemporal
	}
	hours, ok1 := digits(b[:colon])
	minutes, ok2 := digits(b[colon+1 : colon+3])
	secs, ok3 := digits(b[colon+4 : colon+6])
	if !ok1 || !ok2 || !ok3 {
		return 0, errTemporal
	}
	nsec, err := fraction(b[colon+6:])
	if err != nil {
		return 0, err
	}
	d := time.Duration(hours)*time.Hour + time.Duration(minutes)*time.Minute +
		time.Duration(secs)*time.Second + time.Duration(nsec)
	if negative {
		d = -d
	}
	return d, nil
}

// appendDateTimeText writes a time the way the server writes a DATE, DATETIME
// or TIMESTAMP with decimals digits of fractional seconds.
func appendDateTimeText(b []byte, t time.Time, typ, decimals byte) []byte {
	if typ == typeDate || typ == typeNewDate {
		if t.IsZero() {
			return append(b, "0000-00-00"...)
		}
		return t.AppendFormat(b, time.DateOnly)
	}
	if t.IsZero() {
		b = append(b, "0000-00-00 00:00:00"...)
	} else {
		b = t.AppendFormat(b, time.DateTime)
	}
	return appendFraction(b, t.Nanosecond()/1000, decimals)
}

// appendDurationText writes a TIME the way the server writes one.
func appendDurationText(b []byte, d time.Duration, decimals byte) []byte {
	if d < 0 {
		b = append(b, '-')
		d = -d
	}
	h := int64(d / time.Hour)
	m := int64(d % time.Hour / time.Minute)
	s := int64(d % time.Minute / time.Second)
	if h < 10 {
		b = append(b, '0')
	}
	b = appendInt(b, h)
	b = append(b, ':', byte('0'+m/10), byte('0'+m%10), ':', byte('0'+s/10), byte('0'+s%10))
	return appendFraction(b, int(d%time.Second/time.Microsecond), decimals)
}

// appendFraction writes microseconds to decimals digits. A column of no
// declared precision, decimals 31, gets six digits when there is a fraction.
func appendFraction(b []byte, micro int, decimals byte) []byte {
	if decimals > 6 {
		decimals = 0
		if micro != 0 {
			decimals = 6
		}
	}
	if decimals == 0 {
		return b
	}
	b = append(b, '.')
	div := 100000
	for range decimals {
		b = append(b, byte('0'+micro/div%10))
		div /= 10
	}
	return b
}
