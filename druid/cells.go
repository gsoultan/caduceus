// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package druid

import (
	"math"
	"time"
	"unsafe"

	"github.com/gsoultan/caduceus/internal/cell"
	"github.com/gsoultan/caduceus/internal/jsontok"
	"github.com/gsoultan/caduceus/internal/numtext"
)

// A column's code says how its values are decoded into cells. The usual
// tokens of the scalar types are decoded here, without allocating; any
// other, and every value of an array or complex column, goes to rawValue,
// so that results and errors stay what they were.
type code uint8

const (
	codeOther code = iota
	codeTime
	codeInt
	codeFloat
	codeBool
	codeText
)

func codeOf(col Column) code {
	switch col.SQLType {
	case "TIMESTAMP", "DATE":
		return codeTime
	case "BIGINT", "INTEGER", "SMALLINT", "TINYINT":
		return codeInt
	case "DOUBLE", "FLOAT", "REAL", "DECIMAL":
		return codeFloat
	case "BOOLEAN":
		return codeBool
	case "VARCHAR", "CHAR":
		return codeText
	}
	return codeOther
}

// decodeCell sets c to the value tok of col, whose code is k. Text that
// must be unescaped goes into *scratch, which the next row reuses; the rest
// aliases the row.
func decodeCell(c *cell.Cell, col Column, k code, tok []byte, scratch *[]byte) error {
	if fastCell(c, k, tok, scratch) {
		return nil
	}
	v, err := rawValue(col, tok)
	if err != nil {
		return err
	}
	c.SetAny(v)
	return nil
}

// fastCell decodes the usual tokens of the scalar types, reporting false
// for any other, or any it cannot decode, for rawValue to take.
func fastCell(c *cell.Cell, k code, tok []byte, scratch *[]byte) bool {
	switch tok[0] {
	case 'n':
		if string(tok) == "null" {
			c.SetNull()
			return true
		}
		return false
	case 't', 'f':
		if k != codeBool {
			return false
		}
		switch string(tok) {
		case "true":
			c.SetBool(true)
			return true
		case "false":
			c.SetBool(false)
			return true
		}
		return false
	case '[', '{':
		return false
	case '"':
		switch k {
		case codeText, codeFloat, codeTime:
		default:
			return false
		}
		s, grown, ok := jsontok.Text(tok, *scratch)
		*scratch = grown
		if !ok {
			return false
		}
		switch k {
		case codeText:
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
		case codeTime:
			// The parse keeps nothing of its text once it succeeds; one that
			// fails is parsed again by rawValue, whose error owns its text.
			at, err := time.Parse(time.RFC3339Nano, unsafe.String(unsafe.SliceData(s), len(s)))
			if err != nil {
				return false
			}
			c.SetTime(at)
		}
		return true
	}
	if !jsontok.ValidNumber(tok) {
		return false
	}
	switch k {
	case codeInt, codeTime:
		n, err := numtext.ParseInt(tok, 64)
		if err != nil {
			return false
		}
		if k == codeTime {
			c.SetTime(time.UnixMilli(n).UTC())
		} else {
			c.SetInt(n)
		}
	case codeFloat:
		f, err := numtext.ParseFloat(tok, 64)
		if err != nil {
			return false
		}
		c.SetFloat(f)
	case codeBool:
		// A boolean as a number, which Druid sends unless told otherwise.
		c.SetBool(string(tok) != "0")
	case codeText:
		c.SetText(tok)
	default:
		return false
	}
	return true
}
