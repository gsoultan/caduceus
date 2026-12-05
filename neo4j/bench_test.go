// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"bufio"
	"encoding/binary"
	"testing"
)

type replayReader struct {
	data []byte
	off  int
}

func (r *replayReader) Read(p []byte) (int, error) {
	if r.off == len(r.data) {
		r.off = 0
	}
	n := copy(p, r.data[r.off:])
	r.off += n
	return n, nil
}

// recordMessage is a chunked RECORD of an int, a float, a string, a list and
// a node with three properties.
func recordMessage() []byte {
	p := packer{utc: true}
	p.structHeader(1, msgRecord)
	p.listHeader(5)
	p.int(123456)
	p.float(1.5)
	p.string("a string value")
	p.listHeader(3)
	p.int(1)
	p.int(2)
	p.int(3)
	p.structHeader(4, tagNode)
	p.int(7)
	p.stringList([]string{"Person"})
	p.mapHeader(3)
	p.string("name")
	p.string("Ada")
	p.string("born")
	p.int(1815)
	p.string("score")
	p.float(9.5)
	p.string("4:abc:7")
	msg := binary.BigEndian.AppendUint16(nil, uint16(len(p.buf)))
	msg = append(msg, p.buf...)
	return append(msg, 0, 0)
}

func BenchmarkReadRecord(b *testing.B) {
	data := recordMessage()
	c := &Conn{br: bufio.NewReaderSize(&replayReader{data: data}, 64<<10)}
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		tag, u, err := c.read()
		if err != nil || tag != msgRecord {
			b.Fatal(tag, err)
		}
		if _, err := u.value(0); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPackParams(b *testing.B) {
	params := map[string]any{"name": "Ada", "born": 1815, "tags": []string{"a", "b"}, "score": 9.5}
	p := packer{utc: true}
	b.ReportAllocs()
	for b.Loop() {
		p.buf = p.buf[:0]
		if err := p.value(params, 0); err != nil {
			b.Fatal(err)
		}
	}
}
