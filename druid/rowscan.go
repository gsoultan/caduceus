// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package druid

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/gsoultan/caduceus/internal/numtext"
	"time"

	"github.com/gsoultan/caduceus/internal/jsontok"
)

// A row is a JSON array on one line. Rather than decode it into []any with
// encoding/json, the row is split into its values' tokens and each is
// converted straight to its column's type. Arrays and objects, which only
// complex columns hold, still go through encoding/json.

var errRowSyntax = errors.New("druid: decoding a row: malformed JSON")

// splitRow appends the raw tokens of the values of the array in line to toks.
func splitRow(line []byte, toks [][]byte) ([][]byte, error) {
	toks, err := jsontok.SplitArray(line, toks)
	if err != nil {
		return toks, errRowSyntax
	}
	return toks, nil
}

// rawValue converts one value's token to its column's type, as convert
// does with what encoding/json makes of it.
func rawValue(col Column, tok []byte) (any, error) {
	switch tok[0] {
	case 'n':
		if string(tok) == "null" {
			return nil, nil
		}
	case 't':
		if string(tok) == "true" {
			return convert(col, true)
		}
	case 'f':
		if string(tok) == "false" {
			return convert(col, false)
		}
	case '"':
		s, err := jsontok.Unquote(tok)
		if err != nil {
			return nil, err
		}
		return convert(col, s)
	case '[', '{':
		dec := json.NewDecoder(bytes.NewReader(tok))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			return nil, err
		}
		return convert(col, v)
	default:
		if !jsontok.ValidNumber(tok) {
			break
		}
		switch col.SQLType {
		case "BIGINT", "INTEGER", "SMALLINT", "TINYINT":
			return numtext.ParseInt(tok, 64)
		case "DOUBLE", "FLOAT", "REAL", "DECIMAL":
			return numtext.ParseFloat(tok, 64)
		case "TIMESTAMP", "DATE":
			ms, err := numtext.ParseInt(tok, 64)
			if err != nil {
				return nil, err
			}
			return time.UnixMilli(ms).UTC(), nil
		}
		return convert(col, json.Number(tok))
	}
	return nil, errRowSyntax
}
