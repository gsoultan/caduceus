// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

// Oracle data type codes, as the describe reports them and binds use them.
const (
	typeVarchar      = 1
	typeNumber       = 2
	typeBinaryInt    = 3
	typeLong         = 8
	typeROWID        = 11
	typeDate         = 12
	typeRaw          = 23
	typeLongRaw      = 24
	typeLongVarchar  = 94
	typeLongVarRaw   = 95
	typeChar         = 96
	typeBinaryFloat  = 100
	typeBinaryDouble = 101
	typeRefCursor    = 102
	typeObject       = 109
	typeCLOB         = 112
	typeBLOB         = 113
	typeBFILE        = 114
	typeJSON         = 119
	typeVector       = 127
	typeTimestamp    = 180
	typeTimestampTZ  = 181
	typeIntervalYM   = 182
	typeIntervalDS   = 183
	typeTimestampDTY = 187
	typeTimestampTZD = 188
	typeIntervalYMD  = 189
	typeIntervalDSD  = 190
	typeUROWID       = 208
	typeTimestampLTZ = 231
	typeTimestampLZD = 232
	typeBoolean      = 252
)

// Character sets.
const (
	csUS7ASCII     = 1
	csWE8ISO8859P1 = 31
	csWE8MSWIN1252 = 178
	csUTF8         = 871
	csAL32UTF8     = 873
	csAL16UTF16    = 2000
	csAL16UTF16LE  = 2002
)

// Number is an Oracle NUMBER as its exact decimal text, such as "-12.5".
// Values returns one for a NUMBER that is not a whole number in int64's
// range; Scan converts it to the destination's type.
type Number string

// Float64 parses the number.
func (n Number) Float64() (float64, error) { return strconv.ParseFloat(string(n), 64) }

// Int64 parses the number, which must be a whole number.
func (n Number) Int64() (int64, error) { return strconv.ParseInt(string(n), 10, 64) }

func (n Number) String() string { return string(n) }

// decodeNumber turns NUMBER bytes into decimal text.
func decodeNumber(b []byte) (string, error) {
	if len(b) == 0 {
		return "", errMalformed
	}
	if b[0] == 0x80 && len(b) == 1 {
		return "0", nil
	}
	positive := b[0]&0x80 != 0
	var exp int
	digits := b[1:]
	if positive {
		if b[0] == 0xff && len(digits) == 1 && digits[0] == 0x65 {
			return "", errors.New("oracle: NUMBER is +infinity")
		}
		exp = int(b[0]) - 193
	} else {
		if b[0] == 0 && len(digits) == 0 {
			return "", errors.New("oracle: NUMBER is -infinity")
		}
		exp = 62 - int(b[0])
		if n := len(digits); n > 0 && digits[n-1] == 102 {
			digits = digits[:n-1]
		}
	}
	if len(digits) == 0 {
		return "0", nil
	}
	if len(digits) > 20 {
		return "", errMalformed
	}
	// Each byte is a base-100 digit; exp is the power of 100 of the first.
	var sb strings.Builder
	if !positive {
		sb.WriteByte('-')
	}
	pairs := make([]int, len(digits))
	for i, d := range digits {
		if positive {
			pairs[i] = int(d) - 1
		} else {
			pairs[i] = 101 - int(d)
		}
		if pairs[i] < 0 || pairs[i] > 99 {
			return "", errMalformed
		}
	}
	if pairs[0] == 0 {
		return "", errMalformed // not normalized
	}
	var intPart, fracPart strings.Builder
	for i := 0; i <= exp; i++ {
		p := 0
		if i < len(pairs) {
			p = pairs[i]
		}
		if intPart.Len() == 0 {
			if p != 0 {
				intPart.WriteString(strconv.Itoa(p))
			}
		} else {
			fmt.Fprintf(&intPart, "%02d", p)
		}
	}
	if exp < -1 {
		fracPart.WriteString(strings.Repeat("00", -exp-1))
	}
	for i := max(exp+1, 0); i < len(pairs); i++ {
		fmt.Fprintf(&fracPart, "%02d", pairs[i])
	}
	ip := intPart.String()
	if ip == "" {
		ip = "0"
	}
	fp := strings.TrimRight(fracPart.String(), "0")
	if ip == "0" && fp == "" {
		return "0", nil // a malformed zero, such as a negative one
	}
	sb.WriteString(ip)
	if fp != "" {
		sb.WriteByte('.')
		sb.WriteString(fp)
	}
	return sb.String(), nil
}

// encodeNumber turns decimal text, with an optional exponent, into NUMBER
// bytes.
func encodeNumber(s string) ([]byte, error) {
	orig := s
	s = strings.TrimSpace(s)
	neg := false
	if s != "" && (s[0] == '-' || s[0] == '+') {
		neg = s[0] == '-'
		s = s[1:]
	}
	exp10 := 0
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		e, err := strconv.Atoi(s[i+1:])
		if err != nil {
			return nil, fmt.Errorf("oracle: invalid number %q", orig)
		}
		exp10 = e
		s = s[:i]
	}
	intPart, fracPart := s, ""
	if i := strings.IndexByte(s, '.'); i >= 0 {
		intPart, fracPart = s[:i], s[i+1:]
	}
	if intPart == "" && fracPart == "" {
		return nil, fmt.Errorf("oracle: invalid number %q", orig)
	}
	for _, c := range intPart + fracPart {
		if c < '0' || c > '9' {
			return nil, fmt.Errorf("oracle: invalid number %q", orig)
		}
	}
	// digits with the decimal point after point digits.
	digits := intPart + fracPart
	point := len(intPart) + exp10
	digits = strings.TrimLeft(digits, "0")
	point -= len(intPart+fracPart) - len(digits)
	digits = strings.TrimRight(digits, "0")
	if digits == "" {
		return []byte{0x80}, nil
	}
	// Align to base-100 pairs: the point must fall between pairs.
	if point%2 != 0 {
		digits = "0" + digits
		point++
	}
	if len(digits)%2 != 0 {
		digits += "0"
	}
	if len(digits) > 40 {
		// Round to 20 base-100 digits (38 to 40 significant digits).
		return nil, fmt.Errorf("oracle: number %q has more digits than NUMBER keeps", orig)
	}
	exp := point/2 - 1
	if exp > 62 || exp < -65 {
		return nil, fmt.Errorf("oracle: number %q is out of NUMBER's range", orig)
	}
	out := make([]byte, 1, 22)
	for i := 0; i < len(digits); i += 2 {
		p := int(digits[i]-'0')*10 + int(digits[i+1]-'0')
		if neg {
			out = append(out, byte(101-p))
		} else {
			out = append(out, byte(p+1))
		}
	}
	if neg {
		out[0] = byte(62 - exp)
		if len(out) < 21 {
			out = append(out, 102)
		}
	} else {
		out[0] = byte(193 + exp)
	}
	return out, nil
}

// numberValue turns NUMBER text into int64 when it is a whole number that
// fits, and a Number otherwise.
func numberValue(s string) any {
	if !strings.ContainsAny(s, ".eE") {
		if v, err := strconv.ParseInt(s, 10, 64); err == nil {
			return v
		}
	}
	return Number(s)
}

// decodeBinaryDouble decodes BINARY_DOUBLE's order-preserving bytes.
func decodeBinaryDouble(b []byte) (float64, error) {
	if len(b) != 8 {
		return 0, errMalformed
	}
	c := make([]byte, 8)
	copy(c, b)
	if c[0]&0x80 != 0 {
		c[0] &= 0x7f
	} else {
		for i := range c {
			c[i] = ^c[i]
		}
	}
	return math.Float64frombits(binary.BigEndian.Uint64(c)), nil
}

func decodeBinaryFloat(b []byte) (float32, error) {
	if len(b) != 4 {
		return 0, errMalformed
	}
	c := make([]byte, 4)
	copy(c, b)
	if c[0]&0x80 != 0 {
		c[0] &= 0x7f
	} else {
		for i := range c {
			c[i] = ^c[i]
		}
	}
	return math.Float32frombits(binary.BigEndian.Uint32(c)), nil
}

func encodeBinaryDouble(f float64) []byte {
	b := binary.BigEndian.AppendUint64(nil, math.Float64bits(f))
	if b[0]&0x80 == 0 {
		b[0] |= 0x80
	} else {
		for i := range b {
			b[i] = ^b[i]
		}
	}
	return b
}

// decodeTime decodes DATE (7 bytes), TIMESTAMP (7 or 11) and TIMESTAMP
// WITH TIME ZONE (13). Values without a zone come back in UTC; a value with
// a zone holds the instant, in the offset it was stored with when the zone
// is an offset and in UTC when it is a region.
func decodeTime(b []byte) (time.Time, error) {
	if len(b) < 7 {
		return time.Time{}, errMalformed
	}
	year := (int(b[0])-100)*100 + int(b[1]) - 100
	ns := 0
	if len(b) >= 11 {
		ns = int(binary.BigEndian.Uint32(b[7:11]))
	}
	t := time.Date(year, time.Month(b[2]), int(b[3]), int(b[4])-1, int(b[5])-1, int(b[6])-1, ns, time.UTC)
	if len(b) >= 13 {
		if b[11]&0x80 != 0 {
			// A named region: the instant, in UTC. Local fields are marked
			// in the low bit of the last byte.
			if b[12]&1 != 0 {
				return t, errors.New("oracle: a TIMESTAMP WITH TIME ZONE in a named region came in local time; select it with SYS_EXTRACT_UTC or as TIMESTAMP WITH LOCAL TIME ZONE")
			}
			return t, nil
		}
		h, m := int(b[11]&0x3f)-20, int(b[12])-60
		off := h*3600 + m*60
		zone := time.UTC
		if off != 0 {
			sign := '+'
			if off < 0 {
				sign = '-'
			}
			zone = time.FixedZone(fmt.Sprintf("%c%02d:%02d", sign, abs(h), abs(m)), off)
		}
		if b[11]&0x40 != 0 {
			// The fields are local to the offset.
			return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), zone), nil
		}
		t = t.In(zone)
	}
	return t, nil
}

func abs(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

// encodeTimestampTZ encodes a time as TIMESTAMP WITH TIME ZONE: the UTC
// fields then the offset, or, when local is set, the local fields with the
// offset marked as local, which a server on another time zone file version
// needs.
func encodeTimestampTZ(t time.Time, local bool) []byte {
	u := t.UTC()
	if local {
		u = t
	}
	b := make([]byte, 13)
	b[0] = byte(u.Year()/100 + 100)
	b[1] = byte(u.Year()%100 + 100)
	b[2] = byte(u.Month())
	b[3] = byte(u.Day())
	b[4] = byte(u.Hour() + 1)
	b[5] = byte(u.Minute() + 1)
	b[6] = byte(u.Second() + 1)
	binary.BigEndian.PutUint32(b[7:], uint32(u.Nanosecond()))
	_, off := t.Zone()
	b[11] = byte(off/3600 + 20)
	b[12] = byte((off/60)%60 + 60)
	if local {
		b[11] |= 0x40
	}
	return b
}

// decodeIntervalDS decodes INTERVAL DAY TO SECOND.
func decodeIntervalDS(b []byte) (time.Duration, error) {
	if len(b) < 11 {
		return 0, errMalformed
	}
	days := int64(binary.BigEndian.Uint32(b[0:])) - 0x80000000
	h := int64(b[4]) - 60
	m := int64(b[5]) - 60
	s := int64(b[6]) - 60
	ns := int64(binary.BigEndian.Uint32(b[7:])) - 0x80000000
	return time.Duration(days)*24*time.Hour + time.Duration(h)*time.Hour + time.Duration(m)*time.Minute +
		time.Duration(s)*time.Second + time.Duration(ns), nil
}

// IntervalYM is an INTERVAL YEAR TO MONTH.
type IntervalYM struct {
	Years, Months int
}

func (i IntervalYM) String() string {
	sign := "+"
	y, m := i.Years, i.Months
	if y < 0 || m < 0 {
		sign, y, m = "-", -y, -m
	}
	return fmt.Sprintf("%s%02d-%02d", sign, y, m)
}

func decodeIntervalYM(b []byte) (IntervalYM, error) {
	if len(b) < 5 {
		return IntervalYM{}, errMalformed
	}
	return IntervalYM{
		Years:  int(int64(binary.BigEndian.Uint32(b)) - 0x80000000),
		Months: int(b[4]) - 60,
	}, nil
}

// decodeString decodes text in a character set.
func decodeString(b []byte, charset int) (string, error) {
	switch charset {
	case csAL32UTF8, csUTF8, 0:
		if !utf8.Valid(b) {
			return strings.ToValidUTF8(string(b), "�"), nil
		}
		return string(b), nil
	case csAL16UTF16, csAL16UTF16LE:
		if len(b)%2 != 0 {
			return "", errMalformed
		}
		u := make([]uint16, len(b)/2)
		for i := range u {
			if charset == csAL16UTF16LE {
				u[i] = binary.LittleEndian.Uint16(b[2*i:])
			} else {
				u[i] = binary.BigEndian.Uint16(b[2*i:])
			}
		}
		return string(utf16.Decode(u)), nil
	case csUS7ASCII, csWE8ISO8859P1:
		r := make([]rune, len(b))
		for i, c := range b {
			r[i] = rune(c)
		}
		return string(r), nil
	case csWE8MSWIN1252:
		r := make([]rune, len(b))
		for i, c := range b {
			if c >= 0x80 && c < 0xa0 {
				r[i] = cp1252[c-0x80]
			} else {
				r[i] = rune(c)
			}
		}
		return string(r), nil
	}
	return "", fmt.Errorf("oracle: character set %d is not supported", charset)
}

// encodeString encodes text in a character set.
func encodeString(s string, charset int) ([]byte, error) {
	switch charset {
	case csAL32UTF8, csUTF8, 0:
		return []byte(s), nil
	case csAL16UTF16:
		u := utf16.Encode([]rune(s))
		out := make([]byte, 0, 2*len(u))
		for _, c := range u {
			out = binary.BigEndian.AppendUint16(out, c)
		}
		return out, nil
	case csUS7ASCII, csWE8ISO8859P1, csWE8MSWIN1252:
		out := make([]byte, 0, len(s))
		for _, r := range s {
			switch {
			case r < 0x80 || (r < 0x100 && (charset == csWE8ISO8859P1 || r >= 0xa0)):
				if charset == csUS7ASCII && r >= 0x80 {
					out = append(out, '?')
				} else {
					out = append(out, byte(r))
				}
			default:
				c := byte('?')
				if charset == csWE8MSWIN1252 {
					for i, x := range cp1252 {
						if x == r {
							c = byte(0x80 + i)
							break
						}
					}
				}
				out = append(out, c)
			}
		}
		return out, nil
	}
	return nil, fmt.Errorf("oracle: character set %d is not supported", charset)
}

var cp1252 = [32]rune{
	0x20ac, 0x81, 0x201a, 0x0192, 0x201e, 0x2026, 0x2020, 0x2021, 0x02c6, 0x2030, 0x0160, 0x2039, 0x0152, 0x8d, 0x017d, 0x8f,
	0x90, 0x2018, 0x2019, 0x201c, 0x201d, 0x2022, 0x2013, 0x2014, 0x02dc, 0x2122, 0x0161, 0x203a, 0x0153, 0x9d, 0x017e, 0x0178,
}

// rowidString renders a ROWID's parts in Oracle's base-64 text.
func rowidString(objectID, file, block, slot uint64) string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	put := func(out []byte, v uint64, n int) []byte {
		for i := n - 1; i >= 0; i-- {
			out = append(out, alphabet[(v>>(6*uint(i)))&0x3f])
		}
		return out
	}
	out := make([]byte, 0, 18)
	out = put(out, objectID, 6)
	out = put(out, file, 3)
	out = put(out, block, 6)
	out = put(out, slot, 3)
	return string(out)
}
