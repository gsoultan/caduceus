// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package jsontok

import (
	"encoding/json"
	"testing"
)

func FuzzSplitArray(f *testing.F) {
	for _, s := range []string{`[1,"a\"]",[2,{"b":"]"}],null]`, ` [ ] `, `[1,]`, `["\ud800"]`, `null`, ` null `} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		var std []json.RawMessage
		stdErr := json.Unmarshal([]byte(s), &std)
		toks, err := SplitArray([]byte(s), nil)
		if stdErr == nil && std == nil {
			// encoding/json reads a bare null as a nil slice; a row is
			// never null, so SplitArray refuses it.
			if err == nil {
				t.Fatalf("%q: SplitArray took a bare null", s)
			}
			return
		}
		if stdErr == nil {
			// What encoding/json takes, SplitArray splits the same way.
			if err != nil || len(toks) != len(std) {
				t.Fatalf("%q: SplitArray = %d tokens, %v; encoding/json %d", s, len(toks), err, len(std))
			}
			for i := range toks {
				if string(toks[i]) != string(std[i]) {
					t.Fatalf("%q: token %d = %q, want %q", s, i, toks[i], std[i])
				}
			}
			return
		}
		// What it refuses must be refused, unless the error is inside a
		// token, which the caller's decoding of the token finds.
		if err != nil {
			return
		}
		for _, tok := range toks {
			switch tok[0] {
			case '"':
				if _, err := Unquote(tok); err != nil {
					return
				}
			case 'n', 't', 'f':
				if s := string(tok); s != "null" && s != "true" && s != "false" {
					return
				}
			case '[', '{':
				if !json.Valid(tok) {
					return
				}
			default:
				if !ValidNumber(tok) {
					return
				}
			}
		}
		t.Fatalf("%q: SplitArray and every token accept what encoding/json refuses: %v", s, stdErr)
	})
}

func FuzzUnquote(f *testing.F) {
	for _, s := range []string{`"plain"`, `"a\"b"`, `"é😀"`, "\"\xff\"", `"\ud800"`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if len(s) < 2 || s[0] != '"' {
			return
		}
		end, err := skipString([]byte(s), 0)
		if err != nil || end != len(s) {
			return
		}
		var want string
		wantErr := json.Unmarshal([]byte(s), &want)
		got, err := Unquote([]byte(s))
		if (err != nil) != (wantErr != nil) || got != want {
			t.Fatalf("Unquote(%q) = %q, %v; encoding/json %q, %v", s, got, err, want, wantErr)
		}
	})
}

func FuzzValidNumber(f *testing.F) {
	for _, s := range []string{"0", "-1.5e+10", "01", "1.", "-", "1e"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		var n json.Number
		std := json.Unmarshal([]byte(s), &n) == nil && string(n) == s
		if got := ValidNumber([]byte(s)); got != std {
			t.Fatalf("ValidNumber(%q) = %v, encoding/json %v", s, got, std)
		}
	})
}
