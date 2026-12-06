// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"bufio"
	"bytes"
	"strings"
	"testing"
)

// replayReader serves the same bytes over and over without allocating.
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

func benchReply(b *testing.B, reply string) {
	r := reader{r: bufio.NewReaderSize(&replayReader{data: []byte(reply)}, 64<<10)}
	b.SetBytes(int64(len(reply)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := r.reply(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReplyOK(b *testing.B)     { benchReply(b, "+OK\r\n") }
func BenchmarkReplyInt(b *testing.B)    { benchReply(b, ":123456\r\n") }
func BenchmarkReplyBulk64(b *testing.B) { benchReply(b, "$64\r\n"+strings.Repeat("x", 64)+"\r\n") }
func BenchmarkReplyBulk64K(b *testing.B) {
	benchReply(b, "$65536\r\n"+strings.Repeat("x", 65536)+"\r\n")
}

func BenchmarkReplyArray100(b *testing.B) {
	var s bytes.Buffer
	s.WriteString("*100\r\n")
	for range 100 {
		s.WriteString("$5\r\nhello\r\n")
	}
	benchReply(b, s.String())
}

func BenchmarkReplyMap50(b *testing.B) {
	var s bytes.Buffer
	s.WriteString("%50\r\n")
	for i := range 50 {
		s.WriteString("+field")
		s.WriteByte(byte('a' + i%26))
		s.WriteString("\r\n:42\r\n")
	}
	benchReply(b, s.String())
}

func BenchmarkAppendCommand(b *testing.B) {
	args := []any{"HSET", "key:1", "field", 42, "other", []byte("value"), 1.5}
	buf := make([]byte, 0, 256)
	b.ReportAllocs()
	for b.Loop() {
		var err error
		if buf, err = appendCommand(buf[:0], args); err != nil {
			b.Fatal(err)
		}
	}
}
