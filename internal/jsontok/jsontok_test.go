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

// FuzzText checks that Text decodes a string token as encoding/json does,
// and refuses one that encoding/json refuses.
func FuzzText(f *testing.F) {
	for _, s := range []string{`"plain"`, `"a\"b\\c\/d\b\f\n\r\t"`, `"é€"`, `"😀"`, `"\ud800"`, `"\ud800A"`, `"\udc00\ud800"`, "\"\xff\xfe\"", `"é"`, `"\x"`, `"\u12"`, "\"a\x01\"", `"a"b"`, `"\`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		var want string
		wantErr := json.Unmarshal([]byte(s), &want)
		if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
			// A token is the string alone, as SplitArray cuts it.
			return
		}
		buf := []byte("prefix")
		got, grown, ok := Text([]byte(s), buf)
		if string(grown[:6]) != "prefix" {
			t.Fatalf("%q: Text overwrote the buffer's contents: %q", s, grown)
		}
		if ok != (wantErr == nil) {
			t.Fatalf("%q: Text ok=%v, encoding/json error %v", s, ok, wantErr)
		}
		if ok && string(got) != want {
			t.Fatalf("%q: Text = %q, encoding/json %q", s, got, want)
		}
	})
}

func TestTextAliases(t *testing.T) {
	tok := []byte(`"plain é"`)
	got, buf, ok := Text(tok, nil)
	if !ok || string(got) != "plain é" || buf != nil || &got[0] != &tok[1] {
		t.Fatalf("Text copied a token with nothing to decode: %q %v", got, ok)
	}
	if n := testing.AllocsPerRun(100, func() {
		_, buf, _ = Text([]byte(`"a\nb"`), buf[:0])
	}); n != 0 {
		t.Fatalf("Text into a buffer with room allocated %v times", n)
	}
}
