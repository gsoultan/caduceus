// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"encoding/binary"
	"testing"
)

// FuzzResult feeds a hostile server's RESULT frame through everything a
// query reads from it: the frame's flags, the result's metadata, each row,
// and each value's decoding. None of it may panic or run away.
func FuzzResult(f *testing.F) {
	rows := writer{}
	rows.int(resultRows)
	rows.int(0x0001) // global table spec
	rows.int(2)
	rows.string("ks")
	rows.string("t")
	rows.string("a")
	rows.short(uint16(TypeInt))
	rows.string("b")
	rows.short(uint16(TypeList))
	rows.short(uint16(TypeVarchar))
	rows.int(1)
	rows.bytes([]byte{0, 0, 0, 7})
	rows.bytes([]byte{0, 0, 0, 1, 0, 0, 0, 1, 'x'})
	f.Add(byte(0), rows.b)
	f.Add(byte(flagWarning), append([]byte{0, 1, 0, 1, 'w'}, rows.b...))
	f.Add(byte(0), []byte{0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0x7f, 0xff, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, flags byte, body []byte) {
		var h [headerSize]byte
		h[0] = protoVersion | 0x80
		h[1] = flags
		h[4] = opResult
		binary.BigEndian.PutUint32(h[5:], uint32(len(body)))
		fr, err := parseFrame(h, body)
		if err != nil {
			return
		}
		res, err := parseResult(fr)
		if err != nil {
			return
		}
		for n := 0; res.next(); n++ {
			if n > len(body) {
				t.Fatalf("%d rows from a %d-byte body", n, len(body))
			}
			for i, v := range res.row {
				if v != nil {
					_, _ = decode(&res.meta.columns[i].Type, v)
				}
			}
		}
	})
}
