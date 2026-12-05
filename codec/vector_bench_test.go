// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import "testing"

func BenchmarkVector1536(b *testing.B) {
	v := make(Vector, 1536)
	for i := range v {
		v[i] = float32(i) / 7
	}
	text, _, err := v.encodeColumn(nil, 0)
	if err != nil {
		b.Fatal(err)
	}
	var out Vector
	buf := make([]byte, 0, len(text))
	b.SetBytes(int64(len(text)))
	b.ReportAllocs()
	for b.Loop() {
		if buf, _, err = v.encodeColumn(buf[:0], 0); err != nil {
			b.Fatal(err)
		}
		if err := out.scanColumn(0, 0, buf); err != nil {
			b.Fatal(err)
		}
	}
}
