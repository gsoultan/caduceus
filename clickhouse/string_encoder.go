// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import "encoding/binary"

// stringEncoder encodes a String column, each value already as the wire has
// it: its length, then its bytes.
type stringEncoder struct {
	buf []byte
	// ends are where each value ends in buf.
	ends []int
}

func (e *stringEncoder) rows() int { return len(e.ends) }

func (e *stringEncoder) truncate(n int) {
	if n == 0 {
		e.buf = e.buf[:0]
	} else {
		e.buf = e.buf[:e.ends[n-1]]
	}
	e.ends = e.ends[:n]
}

func (e *stringEncoder) prefix(b []byte) []byte { return b }
func (e *stringEncoder) data(b []byte) []byte   { return append(b, e.buf...) }

func (e *stringEncoder) appendZero() {
	e.buf = append(e.buf, 0)
	e.ends = append(e.ends, len(e.buf))
}

func (e *stringEncoder) append(v any) error {
	switch x := v.(type) {
	case string:
		e.buf = append(binary.AppendUvarint(e.buf, uint64(len(x))), x...)
	case []byte:
		e.buf = append(binary.AppendUvarint(e.buf, uint64(len(x))), x...)
	default:
		b, s, err := toBytes(v)
		if err != nil {
			return err
		}
		e.buf = binary.AppendUvarint(e.buf, uint64(len(b)+len(s)))
		e.buf = append(append(e.buf, b...), s...)
	}
	e.ends = append(e.ends, len(e.buf))
	return nil
}

// last is the wire bytes of the last value.
func (e *stringEncoder) last() []byte {
	from := 0
	if n := len(e.ends); n > 1 {
		from = e.ends[n-2]
	}
	return e.buf[from:]
}
