// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package numtext

import (
	"strconv"
	"testing"
)

var sinkI int64
var sinkF float64

func BenchmarkInt(b *testing.B) {
	v := []byte("1234567")
	b.Run("strconv", func(b *testing.B) {
		for b.Loop() {
			sinkI, _ = strconv.ParseInt(string(v), 10, 64)
		}
	})
	b.Run("numtext", func(b *testing.B) {
		for b.Loop() {
			sinkI, _ = ParseInt(v, 64)
		}
	})
}

func BenchmarkFloat(b *testing.B) {
	v := []byte("-12345.625")
	b.Run("strconv", func(b *testing.B) {
		for b.Loop() {
			sinkF, _ = strconv.ParseFloat(string(v), 64)
		}
	})
	b.Run("numtext", func(b *testing.B) {
		for b.Loop() {
			sinkF, _ = ParseFloat(v, 64)
		}
	})
}
