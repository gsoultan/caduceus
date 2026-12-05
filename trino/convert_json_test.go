// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

// FuzzConvertJSON checks that converting a value from its JSON text agrees
// with decoding it with encoding/json and converting that.
func FuzzConvertJSON(f *testing.F) {
	for _, s := range []string{"bigint|123", "double|\"NaN\"", "varchar|\"a\\u00e9\"", "array(integer)|[1,null]", "row(a bigint)|[1]", "boolean|true", "decimal(10,2)|\"1.50\"", "bigint|1.5", "double|-0", "varchar|null"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		typ, tok, ok := bytes.Cut([]byte(s), []byte("|"))
		if !ok || len(tok) == 0 || !json.Valid(tok) {
			return
		}
		ty, err := ParseType(string(typ))
		if err != nil {
			return
		}
		tok = bytes.TrimSpace(tok)
		var v any
		dec := json.NewDecoder(bytes.NewReader(tok))
		dec.UseNumber()
		if err := dec.Decode(&v); err != nil {
			return
		}
		want, wantErr := ty.convert(v)
		got, err := ty.convertJSON(tok)
		if (err != nil) != (wantErr != nil) {
			t.Fatalf("%s %s: convertJSON error %v, convert error %v", typ, tok, err, wantErr)
		}
		if err == nil && fmt.Sprintf("%#v", got) != fmt.Sprintf("%#v", want) {
			t.Fatalf("%s %s: convertJSON %#v, convert %#v", typ, tok, got, want)
		}
	})
}
