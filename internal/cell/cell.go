// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package cell holds one value of a row, decoded from a driver's text or
// JSON into its Go type without boxing it into an any. Drivers that used to
// build a []any for every row (Trino, Druid) decode into a []Cell instead:
// Scan copies a cell into a destination of its own type without an
// allocation, and the []any that Values returns is built only when a caller
// asks for it.
package cell

import (
	"database/sql"
	"math"
	"time"
)

// Kind is the Go type a cell holds.
type Kind uint8

const (
	// Null is SQL NULL.
	Null Kind = iota
	// Int is an int64, in Cell.I.
	Int
	// Float is a float64, in Cell.F.
	Float
	// Bool is a bool, in Cell.I as 0 or 1.
	Bool
	// Text is a string, whose bytes are in Cell.B.
	Text
	// Bytes is a []byte, in Cell.B.
	Bytes
	// Time is a time.Time, in Cell.T.
	Time
	// Any is any other value, already boxed, in Cell.V.
	Any
)

// Cell is one value. B aliases memory the driver reuses for the next row,
// so it is copied whenever it leaves the driver.
type Cell struct {
	Kind Kind
	I    int64
	F    float64
	T    time.Time
	B    []byte
	V    any
}

// SetNull, SetInt and the rest set a cell to a value of their kind.
func (c *Cell) SetNull() { *c = Cell{} }

// SetInt sets c to n.
func (c *Cell) SetInt(n int64) { c.Kind, c.I = Int, n }

// SetFloat sets c to f.
func (c *Cell) SetFloat(f float64) { c.Kind, c.F = Float, f }

// SetBool sets c to b.
func (c *Cell) SetBool(b bool) {
	c.Kind, c.I = Bool, 0
	if b {
		c.I = 1
	}
}

// SetText sets c to the string whose bytes are b; b must stay unchanged
// until the cell is next set.
func (c *Cell) SetText(b []byte) { c.Kind, c.B = Text, b }

// SetBytes sets c to b, which must stay unchanged until the cell is next
// set.
func (c *Cell) SetBytes(b []byte) { c.Kind, c.B = Bytes, b }

// SetTime sets c to t.
func (c *Cell) SetTime(t time.Time) { c.Kind, c.T = Time, t }

// SetAny sets c to v, which is NULL when v is nil.
func (c *Cell) SetAny(v any) {
	if v == nil {
		c.Kind = Null
		return
	}
	c.Kind, c.V = Any, v
}

// Value is the cell as an any: nil, int64, float64, bool, string, []byte
// (a copy of its own), time.Time, or the value SetAny was given.
func (c *Cell) Value() any {
	switch c.Kind {
	case Int:
		return c.I
	case Float:
		return c.F
	case Bool:
		return c.I != 0
	case Text:
		return string(c.B)
	case Bytes:
		return append(make([]byte, 0, len(c.B)), c.B...)
	case Time:
		return c.T
	case Any:
		return c.V
	}
	return nil
}

// Scan copies the cell into dest when dest is a destination the cell's kind
// fits exactly, with no conversion and no allocation beyond the string or
// byte slice that a *string or *[]byte must own: *int64, *int, *int32,
// *float64, *bool, *string, *[]byte, *time.Time, *sql.RawBytes, and the
// sql.Null types of those. It reports false, leaving dest as it was, for
// anything else, which the driver assigns from Value as it always has, so
// that conversions, NULL into a non-pointer and errors stay the driver's
// own.
//
// A *sql.RawBytes takes a copy into the bytes it already holds, reused from
// row to row so that it allocates only to grow, and NULL as nil, as in
// database/sql.
func (c *Cell) Scan(dest any) bool {
	switch d := dest.(type) {
	case *int64:
		if c.Kind == Int {
			*d = c.I
			return true
		}
	case *int:
		if c.Kind == Int && c.I >= math.MinInt && c.I <= math.MaxInt {
			*d = int(c.I)
			return true
		}
	case *int32:
		if c.Kind == Int && c.I >= math.MinInt32 && c.I <= math.MaxInt32 {
			*d = int32(c.I)
			return true
		}
	case *float64:
		switch c.Kind {
		case Float:
			*d = c.F
			return true
		case Int:
			*d = float64(c.I)
			return true
		}
	case *bool:
		if c.Kind == Bool {
			*d = c.I != 0
			return true
		}
	case *string:
		if c.Kind == Text {
			*d = string(c.B)
			return true
		}
	case *[]byte:
		if c.Kind == Bytes {
			// A copy, nil when empty, as the drivers' Assign makes.
			*d = append([]byte(nil), c.B...)
			return true
		}
	case *sql.RawBytes:
		switch c.Kind {
		case Null:
			*d = nil
			return true
		case Text, Bytes:
			*d = append((*d)[:0], c.B...)
			if *d == nil {
				// Empty, which is not NULL.
				*d = sql.RawBytes{}
			}
			return true
		}
	case *time.Time:
		if c.Kind == Time {
			*d = c.T
			return true
		}
	case *sql.NullInt64:
		switch c.Kind {
		case Null:
			*d = sql.NullInt64{}
			return true
		case Int:
			*d = sql.NullInt64{Int64: c.I, Valid: true}
			return true
		}
	case *sql.NullFloat64:
		switch c.Kind {
		case Null:
			*d = sql.NullFloat64{}
			return true
		case Float:
			*d = sql.NullFloat64{Float64: c.F, Valid: true}
			return true
		}
	case *sql.NullBool:
		switch c.Kind {
		case Null:
			*d = sql.NullBool{}
			return true
		case Bool:
			*d = sql.NullBool{Bool: c.I != 0, Valid: true}
			return true
		}
	case *sql.NullString:
		switch c.Kind {
		case Null:
			*d = sql.NullString{}
			return true
		case Text:
			*d = sql.NullString{String: string(c.B), Valid: true}
			return true
		}
	case *sql.NullTime:
		switch c.Kind {
		case Null:
			*d = sql.NullTime{}
			return true
		case Time:
			*d = sql.NullTime{Time: c.T, Valid: true}
			return true
		}
	}
	return false
}
