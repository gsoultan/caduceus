// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"github.com/gsoultan/caduceus/internal/numtext"
	"math"
	"strconv"
	"strings"
	"time"
)

// parseInt reads a decimal integer without converting the bytes to a string.
// A numeric with a zero fraction ("12.000") counts.
func parseInt(src []byte) (int64, error) {
	if i := indexByte(src, '.'); i >= 0 {
		for _, c := range src[i+1:] {
			if c != '0' {
				return 0, ErrOverflow
			}
		}
		src = src[:i]
	}
	if len(src) == 0 {
		return 0, strconv.ErrSyntax
	}
	negative := src[0] == '-'
	digits := src
	if negative || src[0] == '+' {
		digits = src[1:]
	}
	if len(digits) == 0 {
		return 0, strconv.ErrSyntax
	}
	var n uint64
	for _, c := range digits {
		if c < '0' || c > '9' {
			return 0, strconv.ErrSyntax
		}
		if n > (math.MaxUint64-9)/10 {
			return 0, ErrOverflow
		}
		n = n*10 + uint64(c-'0')
	}
	if negative {
		if n > 1<<63 {
			return 0, ErrOverflow
		}
		return -int64(n), nil
	}
	if n > math.MaxInt64 {
		return 0, ErrOverflow
	}
	return int64(n), nil
}

func indexByte(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}

func parseFloat(src []byte) (float64, error) {
	switch string(src) {
	case "Infinity":
		return math.Inf(1), nil
	case "-Infinity":
		return math.Inf(-1), nil
	case "NaN":
		return math.NaN(), nil
	}
	if f, ok := parseDecimalFast(src); ok {
		return f, nil
	}
	return numtext.ParseFloat(src, 64)
}

// exactPow10 holds the powers of ten a float64 represents exactly.
var exactPow10 = [...]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
	1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22}

// parseDecimalFast parses plain decimal text, such as a numeric's "-123.45",
// when the result is exact: at most 15 significant digits and 22 fraction
// digits, so the digits fit a float64 exactly and one correctly rounded
// division by an exact power of ten gives the same float strconv would. It
// reports false for anything else, which strconv then parses.
func parseDecimalFast(src []byte) (float64, bool) {
	i, negative := 0, false
	if len(src) > 0 && (src[0] == '-' || src[0] == '+') {
		negative, i = src[0] == '-', 1
	}
	var mantissa uint64
	digits, fraction, dot, any := 0, 0, false, false
	for ; i < len(src); i++ {
		b := src[i]
		switch {
		case b >= '0' && b <= '9':
			any = true
			if mantissa != 0 || b != '0' {
				digits++
			}
			mantissa = mantissa*10 + uint64(b-'0')
			if dot {
				fraction++
			}
		case b == '.' && !dot:
			dot = true
		default:
			return 0, false
		}
		if digits > 15 || fraction >= len(exactPow10) {
			return 0, false
		}
	}
	if !any {
		return 0, false
	}
	f := float64(mantissa) / exactPow10[fraction]
	if negative {
		f = -f
	}
	return f, true
}

func parseBool(src []byte) (bool, error) {
	switch string(src) {
	case "t", "true", "TRUE", "y", "yes", "on", "1":
		return true, nil
	case "f", "false", "FALSE", "n", "no", "off", "0":
		return false, nil
	}
	return false, strconv.ErrSyntax
}

// decodeByteaText reads bytea's text output: hex, the default since
// PostgreSQL 9.0, or escape, which bytea_output can still choose.
func decodeByteaText(src []byte) ([]byte, error) {
	if len(src) >= 2 && src[0] == '\\' && src[1] == 'x' {
		out := make([]byte, hex.DecodedLen(len(src)-2))
		_, err := hex.Decode(out, src[2:])
		return out, err
	}
	return decodeByteaEscape(src)
}

// decodeByteaEscape reads bytea's escape format, in which a backslash is
// doubled and a byte that is not printable is a backslash and three octal
// digits. It used to be taken for the bytes themselves.
func decodeByteaEscape(src []byte) ([]byte, error) {
	out := make([]byte, 0, len(src))
	for len(src) > 0 {
		b, size, ok := byteaEscaped(src)
		if !ok {
			return nil, strconv.ErrSyntax
		}
		out = append(out, b)
		src = src[size:]
	}
	return out, nil
}

// byteaEscaped reads the byte at the start of src in the escape format, and
// how much text it took.
func byteaEscaped(src []byte) (byte, int, bool) {
	switch {
	case src[0] != '\\':
		return src[0], 1, true
	case len(src) >= 2 && src[1] == '\\':
		return '\\', 2, true
	case len(src) >= 4 && octal(src[1], '3') && octal(src[2], '7') && octal(src[3], '7'):
		return (src[1]-'0')<<6 | (src[2]-'0')<<3 | (src[3] - '0'), 4, true
	}
	return 0, 0, false
}

// octal reports whether c is an octal digit no greater than highest.
func octal(c, highest byte) bool {
	return c >= '0' && c <= highest
}

func formatFloat(f float64) string { return formatFloatBits(f, 64) }

// formatFloatBits renders f as PostgreSQL prints a float8, or a float4 for
// bits 32: the shortest digits that read back the same, in positional form
// unless the exponent is below -4 or at least 15, 6 for a float4. Go's 'g'
// switches at 21 digits, and a float4 widened to float64 printed the digits
// of the widening, 0.10000000149011612 for 0.1.
func formatFloatBits(f float64, bits int) string {
	switch {
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	case math.IsNaN(f):
		return "NaN"
	case f == 0:
		return strconv.FormatFloat(f, 'f', -1, bits)
	}
	e := strconv.FormatFloat(f, 'e', -1, bits)
	exp, _ := strconv.Atoi(e[strings.LastIndexByte(e, 'e')+1:])
	limit := 15
	if bits == 32 {
		limit = 6
	}
	if exp < -4 || exp >= limit {
		return e
	}
	return strconv.FormatFloat(f, 'f', -1, bits)
}

// formatTime renders a timestamp or date the way PostgreSQL does under
// DateStyle ISO. A timestamptz is rendered in UTC.
func formatTime(oid uint32, src []byte) (string, error) {
	switch {
	case oid == Date && len(src) == 4:
		days := be32(src)
		if s, ok := infinite(int64(days), infinityDays, minusInfDays); ok {
			return s, nil
		}
		return withEra(time.Date(2000, 1, 1+int(days), 0, 0, 0, 0, time.UTC), "2006-01-02"), nil
	case (oid == Timestamp || oid == Timestamptz) && len(src) == 8:
		micros := be64(src)
		if s, ok := infinite(micros, infinityMicros, minusInfMicros); ok {
			return s, nil
		}
		text := withEra(microsTime(micros, time.UTC), "2006-01-02 15:04:05.999999")
		if oid == Timestamptz {
			text = insertZone(text)
		}
		return text, nil
	case oid == Time && len(src) == 8:
		return formatTimeOfDay(be64(src)), nil
	}
	return "", errFormat(oid, "string")
}

func infinite(value, positive, negative int64) (string, bool) {
	switch value {
	case positive:
		return "infinity", true
	case negative:
		return "-infinity", true
	}
	return "", false
}

// withEra formats t, writing a year before 1 AD as PostgreSQL does: the year
// counted backwards and a BC suffix.
func withEra(t time.Time, layout string) string {
	if t.Year() > 0 {
		return t.Format(layout)
	}
	// The year is written by hand: moving the date to a year Go can print
	// moved 29 February of a leap year BC to 1 March, its year AD having
	// none. layout begins with the year, "2006".
	return fmt.Sprintf("%04d", 1-t.Year()) + t.Format(layout[4:]) + " BC"
}

// parseEra reads text of a year BC: parse, given the text with its year
// replaced by one of the same leap-ness Go can read, and the date then put in
// its own year, astronomical, 1 BC being year 0. It used to move the date
// the way withEra did, and refused 29 February.
func parseEra(src string, parse func(string) (time.Time, error)) (time.Time, error) {
	dash := strings.IndexByte(src, '-')
	if dash < 1 {
		return time.Time{}, strconv.ErrSyntax
	}
	bc, err := strconv.Atoi(src[:dash])
	if err != nil || bc < 1 {
		return time.Time{}, strconv.ErrSyntax
	}
	year := 1 - bc
	stand := "2001"
	if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
		stand = "2000"
	}
	t, err := parse(stand + src[dash:])
	if err != nil {
		return t, err
	}
	return time.Date(year, t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location()), nil
}

func insertZone(text string) string {
	if strings.HasSuffix(text, " BC") {
		return strings.TrimSuffix(text, " BC") + "+00 BC"
	}
	return text + "+00"
}

// formatInterval renders an interval as PostgreSQL does in its default
// IntervalStyle: each part that is not zero, a unit plural unless the count is
// exactly 1, so -1 years, and a plus sign on a part that follows a negative
// one. It used to write "-1 year" and leave out the plus, so an interval read
// as a string differed from the server's own text of it.
func formatInterval(i interval) string {
	var b strings.Builder
	zero, afterNegative := true, false
	part := func(n int64, unit string) {
		if n == 0 {
			return
		}
		if !zero {
			b.WriteByte(' ')
		}
		if afterNegative && n > 0 {
			b.WriteByte('+')
		}
		b.WriteString(strconv.FormatInt(n, 10))
		b.WriteByte(' ')
		b.WriteString(unit)
		if n != 1 {
			b.WriteByte('s')
		}
		zero, afterNegative = false, n < 0
	}
	part(int64(i.months/12), "year")
	part(int64(i.months%12), "mon")
	part(int64(i.days), "day")
	if !zero && i.micros == 0 {
		return b.String()
	}
	if !zero {
		b.WriteByte(' ')
	}
	micros := i.micros
	switch {
	case micros < 0:
		b.WriteByte('-')
		micros = -micros
	case afterNegative:
		b.WriteByte('+')
	}
	hours, rest := micros/3_600_000_000, micros%3_600_000_000
	b.WriteString(pad2(hours))
	b.WriteByte(':')
	b.WriteString(pad2(rest / 60_000_000))
	b.WriteByte(':')
	b.WriteString(pad2(rest % 60_000_000 / 1_000_000))
	if fraction := rest % 1_000_000; fraction != 0 {
		b.WriteString(strings.TrimRight("."+strconv.FormatInt(1_000_000+fraction, 10)[1:], "0"))
	}
	return b.String()
}

func pad2(n int64) string {
	if n < 10 {
		return "0" + strconv.FormatInt(n, 10)
	}
	return strconv.FormatInt(n, 10)
}

func formatUUID(src []byte) string {
	var out [36]byte
	hex.Encode(out[0:8], src[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], src[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], src[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], src[8:10])
	out[23] = '-'
	hex.Encode(out[24:], src[10:16])
	return string(out[:])
}

// parseUUID reads a UUID in any of the forms PostgreSQL accepts: with or
// without hyphens and braces.
func parseUUID(text string) ([16]byte, error) {
	var out [16]byte
	clean := strings.NewReplacer("-", "", "{", "", "}", "").Replace(text)
	if len(clean) != 32 {
		return out, strconv.ErrSyntax
	}
	_, err := hex.Decode(out[:], []byte(clean))
	return out, err
}

// parseTimestampText reads a timestamp in DateStyle ISO, which is what the
// server sends unless a session changed it.
func parseTimestampText(oid uint32, src string) (time.Time, error) {
	switch src {
	case "infinity", "-infinity":
		return time.Time{}, errInfinite
	}
	parse := func(src string) (time.Time, error) {
		switch oid {
		case Date:
			return time.Parse("2006-01-02", src)
		case Timestamptz:
			return parseWithZone(src)
		}
		t, err := time.Parse("2006-01-02 15:04:05.999999999", src)
		if err != nil && oid != Timestamp {
			t, err = untypedTime(src)
		}
		return t, err
	}
	var t time.Time
	var err error
	if before, bc := strings.CutSuffix(src, " BC"); bc {
		t, err = parseEra(before, parse)
	} else {
		t, err = parse(src)
	}
	if err == nil && oid == Timestamptz {
		t = t.In(time.Local)
	}
	return t, err
}

// untypedTime reads the text of a time whose type is not known, as a field
// of a record is: a timestamptz's, with its zone, or a date's.
func untypedTime(src string) (time.Time, error) {
	if t, err := parseWithZone(src); err == nil {
		return t, nil
	}
	return time.Parse("2006-01-02", src)
}

func parseWithZone(src string) (time.Time, error) {
	for _, layout := range []string{"2006-01-02 15:04:05.999999999-07", "2006-01-02 15:04:05.999999999-07:00", "2006-01-02 15:04:05.999999999-07:00:00"} {
		if t, err := time.Parse(layout, src); err == nil {
			return t, nil
		}
	}
	return time.Time{}, strconv.ErrSyntax
}

func hexString(b []byte) string { return hex.EncodeToString(b) }

// formatTimeOfDay renders a time's microseconds since midnight as PostgreSQL
// does. Its range ends at 24:00:00 inclusive, which a time.Time would wrap to
// 00:00:00.
func formatTimeOfDay(micros int64) string {
	seconds, fraction := micros/1_000_000, micros%1_000_000
	b := fmt.Appendf(nil, "%02d:%02d:%02d", seconds/3600, seconds/60%60, seconds%60)
	if fraction != 0 {
		b = fmt.Appendf(b, ".%06d", fraction)
		b = bytes.TrimRight(b, "0")
	}
	return string(b)
}
