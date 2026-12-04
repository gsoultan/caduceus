// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import (
	"encoding/binary"
	"strconv"
	"time"
)

// pad appends v in at least width digits.
func pad(b []byte, v int64, width int) []byte {
	s := strconv.FormatInt(v, 10)
	for range width - len(s) {
		b = append(b, '0')
	}
	return append(b, s...)
}

// appendFraction appends microseconds to fsp digits, after a point.
func appendFraction(b []byte, micros int64, fsp int) []byte {
	if fsp <= 0 {
		return b
	}
	b = append(b, '.')
	s := pad(nil, micros, 6)
	return append(b, s[:min(fsp, 6)]...)
}

// formatDate formats DATE's three bytes: day in 5 bits, month in 4, year above.
func formatDate(v uint64) string {
	b := pad(nil, int64(v>>9), 4)
	b = pad(append(b, '-'), int64(v>>5&15), 2)
	b = pad(append(b, '-'), int64(v&31), 2)
	return string(b)
}

func appendDateTime(b []byte, year, month, day, hour, minute, second int64) []byte {
	b = pad(b, year, 4)
	b = pad(append(b, '-'), month, 2)
	b = pad(append(b, '-'), day, 2)
	b = pad(append(b, ' '), hour, 2)
	b = pad(append(b, ':'), minute, 2)
	return pad(append(b, ':'), second, 2)
}

// fractionBytes reads the fractional part a TIME2, DATETIME2 or TIMESTAMP2
// of precision fsp stores after its integer part, as microseconds.
func fractionBytes(b []byte, fsp int) (micros int64, n int, ok bool) {
	n = (fsp + 1) / 2
	if len(b) < n {
		return 0, 0, false
	}
	v := int64(beUint(b[:n]))
	switch n {
	case 1:
		v *= 10000
	case 2:
		v *= 100
	}
	return v, n, true
}

// datetime2 reads MySQL 5.6's DATETIME: five big-endian bytes less 2^39,
// year*13+month in 17 bits, then day, hour, minute and second.
func datetime2(b []byte, fsp int) (any, int, error) {
	if fsp > 6 || len(b) < 5 {
		return nil, -1, nil
	}
	packed := int64(beUint(b[:5])) - 0x8000000000
	micros, n, ok := fractionBytes(b[5:], fsp)
	if !ok {
		return nil, -1, nil
	}
	if packed < 0 {
		packed = -packed
	}
	ymd, hms := packed>>17, packed%(1<<17)
	ym := ymd >> 5
	out := appendDateTime(nil, ym/13, ym%13, ymd%(1<<5), hms>>12, hms>>6%(1<<6), hms%(1<<6))
	return string(appendFraction(out, micros, fsp)), 5 + n, nil
}

// timestamp2 reads MySQL 5.6's TIMESTAMP: four big-endian bytes of seconds
// since 1970, then the fraction.
func timestamp2(b []byte, fsp int) (any, int, error) {
	if fsp > 6 || len(b) < 4 {
		return nil, -1, nil
	}
	micros, n, ok := fractionBytes(b[4:], fsp)
	if !ok {
		return nil, -1, nil
	}
	return formatTimestamp(int64(binary.BigEndian.Uint32(b)), micros, fsp), 4 + n, nil
}

func formatTimestamp(seconds, micros int64, fsp int) string {
	if seconds == 0 && micros == 0 {
		return string(appendFraction([]byte("0000-00-00 00:00:00"), 0, fsp))
	}
	t := time.Unix(seconds, 0).UTC()
	out := appendDateTime(nil, int64(t.Year()), int64(t.Month()), int64(t.Day()), int64(t.Hour()), int64(t.Minute()), int64(t.Second()))
	return string(appendFraction(out, micros, fsp))
}

// time2 reads MySQL 5.6's TIME, as the server's my_time_packed_from_binary
// does: an integer part offset by 2^23 and a fraction whose width depends on
// the precision, borrowing from the integer part when negative.
func time2(b []byte, fsp int) (any, int, error) {
	var packed int64
	var n int
	switch {
	case fsp > 6:
		return nil, -1, nil
	case fsp >= 5:
		if len(b) < 6 {
			return nil, -1, nil
		}
		packed, n = int64(beUint(b[:6]))-0x800000000000, 6
	default:
		if len(b) < 3 {
			return nil, -1, nil
		}
		intpart := int64(beUint(b[:3])) - 0x800000
		switch {
		case fsp == 0:
			packed, n = intpart<<24, 3
		case fsp <= 2:
			if len(b) < 4 {
				return nil, -1, nil
			}
			frac := int64(b[3])
			if intpart < 0 && frac != 0 {
				intpart++
				frac -= 0x100
			}
			packed, n = intpart<<24+frac*10000, 4
		default:
			if len(b) < 5 {
				return nil, -1, nil
			}
			frac := int64(binary.BigEndian.Uint16(b[3:]))
			if intpart < 0 && frac != 0 {
				intpart++
				frac -= 0x10000
			}
			packed, n = intpart<<24+frac*100, 5
		}
	}
	return formatPackedTime(packed, fsp), n, nil
}

// formatPackedTime formats the server's packed TIME: hours, minutes and
// seconds above 24 bits of microseconds.
func formatPackedTime(packed int64, fsp int) string {
	var out []byte
	if packed < 0 {
		out = append(out, '-')
		packed = -packed
	}
	hms, micros := packed>>24, packed%(1<<24)
	out = pad(out, hms>>12%(1<<10), 2)
	out = pad(append(out, ':'), hms>>6%(1<<6), 2)
	out = pad(append(out, ':'), hms%(1<<6), 2)
	return string(appendFraction(out, micros, fsp))
}

// formatPackedDateTime formats the server's packed DATETIME, as JSON stores
// it: year*13+month, day, hour, minute and second above 24 bits of
// microseconds.
func formatPackedDateTime(packed int64, date bool) string {
	if packed < 0 {
		packed = -packed
	}
	ymdhms, micros := packed>>24, packed%(1<<24)
	ymd, hms := ymdhms>>17, ymdhms%(1<<17)
	ym := ymd >> 5
	out := appendDateTime(nil, ym/13, ym%13, ymd%(1<<5), hms>>12, hms>>6%(1<<6), hms%(1<<6))
	if date {
		return string(out[:10])
	}
	if micros != 0 {
		out = appendFraction(out, micros, 6)
	}
	return string(out)
}

// oldTime reads TIME before MySQL 5.6: HHMMSS as a signed three-byte integer.
func oldTime(b []byte) (any, int, error) {
	if len(b) < 3 {
		return nil, -1, nil
	}
	v := int64(leUint(b[:3])<<40) >> 40
	var out []byte
	if v < 0 {
		out = append(out, '-')
		v = -v
	}
	out = pad(out, v/10000, 2)
	out = pad(append(out, ':'), v/100%100, 2)
	out = pad(append(out, ':'), v%100, 2)
	return string(out), 3, nil
}

// oldDateTime reads DATETIME before MySQL 5.6: YYYYMMDDHHMMSS as an integer.
func oldDateTime(b []byte) (any, int, error) {
	if len(b) < 8 {
		return nil, -1, nil
	}
	v := int64(binary.LittleEndian.Uint64(b))
	if v < 0 {
		return nil, -1, nil
	}
	d, t := v/1000000, v%1000000
	return string(appendDateTime(nil, d/10000, d/100%100, d%100, t/10000, t/100%100, t%100)), 8, nil
}
