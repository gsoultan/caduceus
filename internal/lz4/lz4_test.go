// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package lz4

import (
	"bytes"
	"math/rand/v2"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	random := make([]byte, 100000)
	for i := range random {
		random[i] = byte(r.IntN(256))
	}
	words := bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog "), 3000)
	for _, src := range [][]byte{nil, {1}, []byte("short"), bytes.Repeat([]byte{0}, 100000), random, words, append(words[:1000:1000], random[:5000]...)} {
		enc := Encode(nil, src)
		if len(enc) > CompressBound(len(src)) {
			t.Errorf("%d bytes took %d", len(src), len(enc))
		}
		dec := make([]byte, len(src))
		if err := Decode(dec, enc); err != nil || !bytes.Equal(dec, src) {
			t.Fatalf("%d bytes: %v", len(src), err)
		}
	}
	if len(Encode(nil, words)) > len(words)/10 {
		t.Error("repetitive text barely compressed")
	}
}

func FuzzDecode(f *testing.F) {
	f.Add(Encode(nil, []byte("hello hello hello hello hello")), 29)
	f.Fuzz(func(t *testing.T, src []byte, n int) {
		if n < 0 || n > 1<<20 {
			return
		}
		_ = Decode(make([]byte, n), src)
	})
}

func FuzzRoundTrip(f *testing.F) {
	f.Add([]byte("abcabcabcabcabcabcabcabcabc"))
	f.Fuzz(func(t *testing.T, src []byte) {
		dec := make([]byte, len(src))
		if err := Decode(dec, Encode(nil, src)); err != nil || !bytes.Equal(dec, src) {
			t.Fatalf("%q: %v", src, err)
		}
	})
}
