// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package hive

import (
	"bufio"
	"bytes"
	"testing"

	"github.com/gsoultan/caduceus/internal/thrift"
)

// fetchReply is a FetchResults reply of n rows: a BIGINT and a STRING.
func fetchReply(n int) []byte {
	var w thrift.Writer
	w.MessageBegin("FetchResults", thrift.Reply, 3)
	w.Field(thrift.Struct, 0)
	okStatus(&w)
	w.Field(thrift.Struct, 3)
	w.Field(thrift.I64, 1)
	w.I64(0)
	w.Field(thrift.List, 3)
	w.ListBegin(thrift.Struct, 2)
	w.Field(thrift.Struct, 4)
	w.Field(thrift.List, 1)
	w.ListBegin(thrift.I64, n)
	for i := range n {
		w.I64(int64(i))
	}
	w.Field(thrift.String, 2)
	w.Binary(nil)
	w.FieldStop()
	w.FieldStop()
	w.Field(thrift.Struct, 7)
	w.Field(thrift.List, 1)
	w.ListBegin(thrift.String, n)
	for range n {
		w.String("a string value of some length")
	}
	w.Field(thrift.String, 2)
	w.Binary(nil)
	w.FieldStop()
	w.FieldStop()
	w.FieldStop()
	w.FieldStop()
	w.FieldStop()
	return w.B
}

func BenchmarkFetch1000(b *testing.B) {
	data := fetchReply(1000)
	src := bytes.NewReader(data)
	br := bufio.NewReaderSize(src, 64<<10)
	r := thrift.NewReader(br, 64<<20)
	meta := []Column{{Name: "i", typeID: typeBigInt}, {Name: "s", typeID: typeString}}
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		src.Reset(data)
		br.Reset(src)
		r.Reset()
		s, err := r.Reply("FetchResults", 3)
		if err != nil {
			b.Fatal(err)
		}
		cols, n, err := readBatch(s.Struct(0).Struct(3), 2)
		if err != nil || n != 1000 {
			b.Fatal(n, err)
		}
		for i := range n {
			for j := range cols {
				if _, err := cols[j].value(&meta[j], i); err != nil {
					b.Fatal(err)
				}
			}
		}
	}
}
