// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package druid

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

// decodeRowJSON is how rows were decoded before splitRow and rawValue: with
// encoding/json, then convert. The two must agree.
func decodeRowJSON(line []byte, cols []Column) ([]any, bool) {
	var raw []any
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber()
	if err := dec.Decode(&raw); err != nil || len(raw) != len(cols) {
		return nil, false
	}
	if len(bytes.TrimSpace(line[dec.InputOffset():])) != 0 {
		return nil, false
	}
	out := make([]any, len(raw))
	for i, v := range raw {
		value, err := convert(cols[i], v)
		if err != nil {
			return nil, false
		}
		out[i] = value
	}
	return out, true
}

func decodeRowFast(line []byte, cols []Column) ([]any, bool) {
	toks, err := splitRow(line, nil)
	if err != nil || len(toks) != len(cols) {
		return nil, false
	}
	out := make([]any, len(toks))
	for i, tok := range toks {
		value, err := rawValue(cols[i], tok)
		if err != nil {
			return nil, false
		}
		out[i] = value
	}
	return out, true
}

var scanColumns = []Column{
	{Name: "t", Type: "LONG", SQLType: "TIMESTAMP"},
	{Name: "n", Type: "LONG", SQLType: "BIGINT"},
	{Name: "s", Type: "STRING", SQLType: "VARCHAR"},
	{Name: "f", Type: "DOUBLE", SQLType: "DOUBLE"},
	{Name: "a", Type: "ARRAY<LONG>", SQLType: "ARRAY"},
	{Name: "b", Type: "LONG", SQLType: "BOOLEAN"},
	{Name: "o", Type: "COMPLEX<json>", SQLType: "OTHER"},
}

func FuzzRowScan(f *testing.F) {
	for _, s := range []string{
		`["2026-01-02T03:04:05Z",7,"x","NaN",[1,2],1,{"k":[1,"]"]}]`,
		`[1767322800000,-0,"a\"b\u00e9",1e-3,null,true,"x"]`,
		` [ null , 1 , "" , 2 , "[1]" , false , [] ] `,
		`[1,2,"\ud800",3,[],0,01]`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, line string) {
		want, wantOK := decodeRowJSON([]byte(line), scanColumns)
		got, gotOK := decodeRowFast([]byte(line), scanColumns)
		if gotOK != wantOK {
			// The fast path may refuse a row that encoding/json takes only
			// where the old path would have failed on it later anyway.
			t.Fatalf("%q: fast ok=%v, encoding/json ok=%v", line, gotOK, wantOK)
		}
		if gotOK && fmt.Sprintf("%#v", got) != fmt.Sprintf("%#v", want) {
			t.Fatalf("%q:\n fast %#v\n json %#v", line, got, want)
		}
	})
}
