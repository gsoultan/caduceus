// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"bytes"
	"encoding/base64"
	"math"
	"time"

	"github.com/gsoultan/caduceus/internal/cell"
	"github.com/gsoultan/caduceus/internal/jsontok"
	"github.com/gsoultan/caduceus/internal/numtext"
)

// A column's code says how its values are decoded into cells. The usual
// tokens of the scalar types are decoded here, without allocating; any
// other, and every value of an array, map, row or unknown type, goes to
// convertJSON, so that results and errors stay what they were.
type code uint8

const (
	codeOther code = iota
	codeBool
	codeInt
	codeFloat
	// codeText is a type whose values are strings: varchar, char, json,
	// uuid, time, the intervals and the rest that convert passes on.
	codeText
	// codeDecimal is decimal, a string too, but never a boolean.
	codeDecimal
	codeBinary
	codeDate
	codeTimestamp
	codeTimestampZone
)

func codeOf(t *Type) code {
	switch t.Name {
	case "boolean":
		return codeBool
	case "tinyint", "smallint", "integer", "bigint":
		return codeInt
	case "real", "double":
		return codeFloat
	case "decimal":
		return codeDecimal
	case "varbinary":
		return codeBinary
	case "date":
		return codeDate
	case "timestamp":
		return codeTimestamp
	case "timestamp with time zone":
		return codeTimestampZone
	case "array", "map", "row":
		return codeOther
	}
	return codeText
}

// decoder decodes the values of a row into cells. Text that must be
// unescaped, and decoded varbinary, go into scratch, which the next row
// reuses; the rest of the text aliases the page.
type decoder struct {
	scratch []byte
	// zone and loc are the last zone a timestamp with time zone named, and
	// its location.
	zone []byte
	loc  *time.Location
}

// decode sets c to the value tok of a column of type t and code k.
func (d *decoder) decode(c *cell.Cell, t *Type, k code, tok []byte) error {
	if ok := d.fast(c, k, tok); ok {
		return nil
	}
	v, err := t.convertJSON(tok)
	if err != nil {
		return err
	}
	c.SetAny(v)
	return nil
}

// fast decodes the usual tokens of the scalar types, reporting false for
// any other, or any it cannot decode, for convertJSON to take.
func (d *decoder) fast(c *cell.Cell, k code, tok []byte) bool {
	switch tok[0] {
	case 'n':
		if string(tok) == "null" {
			c.SetNull()
			return true
		}
		return false
	case 't', 'f':
		if k == codeBool || k == codeText {
			// convert passes a boolean on as a bool for the text types.
			switch string(tok) {
			case "true":
				c.SetBool(true)
				return true
			case "false":
				c.SetBool(false)
				return true
			}
		}
		return false
	case '[', '{':
		return false
	case '"':
		return d.str(c, k, tok)
	}
	if !jsontok.ValidNumber(tok) {
		return false
	}
	switch k {
	case codeInt:
		n, err := numtext.ParseInt(tok, 64)
		if err != nil {
			return false
		}
		c.SetInt(n)
	case codeFloat:
		f, err := numtext.ParseFloat(tok, 64)
		if err != nil {
			return false
		}
		c.SetFloat(f)
	case codeText, codeDecimal:
		// A number in a text column, such as a decimal, is its text.
		c.SetText(tok)
	default:
		return false
	}
	return true
}

func (d *decoder) str(c *cell.Cell, k code, tok []byte) bool {
	switch k {
	case codeText, codeDecimal, codeFloat, codeBinary, codeDate, codeTimestamp, codeTimestampZone:
	default:
		return false
	}
	s, scratch, ok := jsontok.Text(tok, d.scratch)
	d.scratch = scratch
	if !ok {
		return false
	}
	switch k {
	case codeText, codeDecimal:
		c.SetText(s)
	case codeFloat:
		switch string(s) {
		case "NaN":
			c.SetFloat(math.NaN())
		case "Infinity":
			c.SetFloat(math.Inf(1))
		case "-Infinity":
			c.SetFloat(math.Inf(-1))
		default:
			return false
		}
	case codeBinary:
		start := len(d.scratch)
		out := append(d.scratch, make([]byte, base64.StdEncoding.DecodedLen(len(s)))...)
		n, err := base64.StdEncoding.Decode(out[start:], s)
		if err != nil {
			return false
		}
		d.scratch = out[:start+n]
		c.SetBytes(out[start : start+n : start+n])
	case codeDate:
		at, ok := fastTimestamp(s, time.UTC)
		if !ok || len(s) != len("2006-01-02") {
			return false
		}
		c.SetTime(at)
	case codeTimestamp:
		at, ok := fastTimestamp(s, time.UTC)
		if !ok || len(s) == len("2006-01-02") {
			return false
		}
		c.SetTime(at)
	case codeTimestampZone:
		// 2001-08-22 03:04:05.321 America/Los_Angeles, or with an offset.
		first := bytes.IndexByte(s, ' ')
		if first < 0 {
			return false
		}
		second := bytes.IndexByte(s[first+1:], ' ')
		if second < 0 {
			return false
		}
		second += first + 1
		loc := d.location(s[second+1:])
		if loc == nil {
			return false
		}
		at, ok := fastTimestamp(s[:second], loc)
		if !ok || second == len("2006-01-02") {
			return false
		}
		c.SetTime(at)
	}
	return true
}

// location is the zone's location, the last one kept for the next value,
// which mostly names the same. It is nil for a zone location refuses.
func (d *decoder) location(zone []byte) *time.Location {
	if d.loc != nil && bytes.Equal(zone, d.zone) {
		return d.loc
	}
	loc, err := location(string(zone))
	if err != nil {
		return nil
	}
	d.zone = append(d.zone[:0], zone...)
	d.loc = loc
	return loc
}

// fastTimestamp parses 2006-01-02, or 2006-01-02 15:04:05 with a fraction
// of one to twelve digits, of which it keeps nine, as time.ParseInLocation
// and parseTimestamp do, but some three times faster. It reports false for
// text in any other form, or out of range, for parseTimestamp to refuse
// with its error, or to take, such as an hour of one digit.
func fastTimestamp(b []byte, loc *time.Location) (time.Time, bool) {
	if len(b) < 10 || b[4] != '-' || b[7] != '-' {
		return time.Time{}, false
	}
	year, ok1 := digits(b[0:4])
	month, ok2 := digits(b[5:7])
	day, ok3 := digits(b[8:10])
	if !ok1 || !ok2 || !ok3 || month < 1 || month > 12 || day < 1 || day > daysIn(month, year) {
		return time.Time{}, false
	}
	if len(b) == 10 {
		return time.Date(year, time.Month(month), day, 0, 0, 0, 0, loc), true
	}
	if len(b) < 19 || b[10] != ' ' || b[13] != ':' || b[16] != ':' {
		return time.Time{}, false
	}
	hour, ok1 := digits(b[11:13])
	minute, ok2 := digits(b[14:16])
	sec, ok3 := digits(b[17:19])
	if !ok1 || !ok2 || !ok3 || hour > 23 || minute > 59 || sec > 59 {
		return time.Time{}, false
	}
	nsec := 0
	if frac := b[19:]; len(frac) > 0 {
		if frac[0] != '.' || len(frac) < 2 || len(frac) > 13 {
			return time.Time{}, false
		}
		frac = frac[1:]
		for i, c := range frac {
			if c < '0' || c > '9' {
				return time.Time{}, false
			}
			if i < 9 {
				nsec = nsec*10 + int(c-'0')
			}
		}
		for i := len(frac); i < 9; i++ {
			nsec *= 10
		}
	}
	return time.Date(year, time.Month(month), day, hour, minute, sec, nsec, loc), true
}

// digits is the value of b, which must be all decimal digits.
func digits(b []byte) (int, bool) {
	n := 0
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	return n, true
}

func daysIn(month, year int) int {
	switch month {
	case 2:
		if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
			return 29
		}
		return 28
	case 4, 6, 9, 11:
		return 30
	}
	return 31
}
