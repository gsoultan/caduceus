// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package milvus

import (
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	pw "github.com/gsoultan/caduceus/internal/protowire"
)

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("milvus://root:p%40ss@db.example/analytics?timeout=5&tls=true")
	if err != nil {
		t.Fatal(err)
	}
	if c.Address != "db.example:19530" || c.User != "root" || c.Password != "p@ss" || c.Database != "analytics" || c.TLS == nil || c.TLS.ServerName != "db.example" || c.Timeout.Seconds() != 5 {
		t.Errorf("got %+v", c)
	}
	c, err = ParseConfig("milvus://[::1]:1?token=abc")
	if err != nil || c.Address != "[::1]:1" || c.Token != "abc" || c.TLS != nil {
		t.Errorf("got %+v, %v", c, err)
	}
	for _, bad := range []string{"localhost:19530", "pg://h", "milvus://", "milvus://h:99999", "milvus://h/a/b", "milvus://h?x=1", "milvus://h?tls=maybe", "milvus://u:%zz@h"} {
		if _, err := ParseConfig(bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%s: %v", bad, err)
		}
	}
	if _, err := ParseConfig("milvus://u:hunter2@h?x=1"); strings.Contains(err.Error(), "hunter2") {
		t.Error("the error quotes the password")
	}
}

func roundTrip(t *testing.T, c Column) Column {
	t.Helper()
	var e pw.Encoder
	if err := encodeColumn(&e, &c); err != nil {
		t.Fatalf("%s: %v", c.Name, err)
	}
	var got Column
	err := pw.Each(e.Buf, func(f pw.Field) error {
		var err error
		got, err = decodeColumn(f.Bytes)
		return err
	})
	if err != nil {
		t.Fatalf("%s: %v", c.Name, err)
	}
	return got
}

func TestColumnRoundTrip(t *testing.T) {
	for _, c := range []Column{
		BoolColumn("b", []bool{true, false}),
		Int32Column("i", []int32{-1, math.MaxInt32, math.MinInt32}),
		Int64Column("l", []int64{-1, math.MaxInt64, math.MinInt64}),
		FloatColumn("f", []float32{1.5, float32(math.Inf(-1))}),
		DoubleColumn("d", []float64{0.1, -2}),
		VarCharColumn("s", []string{"", "é"}),
		JSONColumn("j", [][]byte{[]byte(`{"a":1}`), []byte(`null`)}),
		{Name: "a", Type: Array, ElementType: Int64, Values: []any{[]int64{1, 2}, []int64{-3}}},
		{Name: "v", Type: FloatVector, Dim: 2, Values: [][]float32{{1, 2}, {3, 4}}},
		{Name: "bv", Type: BinaryVector, Dim: 16, Values: [][]byte{{1, 2}, {3, 4}}},
		{Name: "hv", Type: Float16Vector, Dim: 2, Values: [][]byte{{1, 2, 3, 4}}},
		SparseVectorColumn("sv", []SparseVector{{Indices: []uint32{3, 7}, Values: []float32{1, 2}}, {}}),
		{Name: "n", Type: Int64, Values: []int64{1, 0}, Valid: []bool{true, false}},
	} {
		got := roundTrip(t, c)
		if c.Type == SparseFloatVector {
			c.Dim = 8
		}
		if c.Type == FloatVector && c.Dim == 0 {
			c.Dim = 2
		}
		// An empty sparse vector comes back with empty slices.
		if c.Type == SparseFloatVector {
			c.Values.([]SparseVector)[1] = SparseVector{Indices: []uint32{}, Values: []float32{}}
		}
		if !reflect.DeepEqual(got, c) {
			t.Errorf("%s:\n got %#v\nwant %#v", c.Name, got, c)
		}
	}
	if v := (&Column{Type: Int64, Values: []int64{1, 0}, Valid: []bool{true, false}}).Value(1); v != nil {
		t.Errorf("NULL = %v", v)
	}
}

func TestColumnErrors(t *testing.T) {
	for _, c := range []Column{
		{Name: "x", Type: Int64, Values: []int32{1}},
		{Name: "x", Type: FloatVector, Values: [][]float32{{1, 2}, {3}}},
		{Name: "x", Type: BinaryVector, Values: [][]byte{{1}}},
		{Name: "x", Type: BinaryVector, Dim: 8, Values: [][]byte{{1, 2}}},
		{Name: "x", Type: JSON, Values: [][]byte{[]byte("{")}},
		{Name: "x", Type: Array, Values: []any{}},
		{Name: "x", Type: Array, ElementType: Int64, Values: []any{[]string{"a"}}},
		SparseVectorColumn("x", []SparseVector{{Indices: []uint32{1, 1}, Values: []float32{1, 2}}}),
		SparseVectorColumn("x", []SparseVector{{Indices: []uint32{1}, Values: nil}}),
		{Name: "x", Type: Geometry, Values: []string{"POINT(0 0)"}},
	} {
		var e pw.Encoder
		if err := encodeColumn(&e, &c); err == nil {
			t.Errorf("%#v was accepted", c)
		}
	}
}

// Geometry is a type this client does not write.
const Geometry DataType = 24

func frame(msg []byte) []byte {
	out := make([]byte, 5+len(msg))
	binary.BigEndian.PutUint32(out[1:], uint32(len(msg)))
	copy(out[5:], msg)
	return out
}

func fakeServer(t *testing.T, handler func(method string, body []byte) []byte, header *http.Header) *Client {
	t.Helper()
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if header != nil {
			*header = r.Header.Clone()
		}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		w.Write(frame(handler(strings.TrimPrefix(r.URL.Path, service), body[min(5, len(body)):])))
		w.Header().Set("Grpc-Status", "0")
	}))
	s.EnableHTTP2 = true
	s.StartTLS()
	t.Cleanup(s.Close)
	c, err := NewClient(Config{Address: strings.TrimPrefix(s.URL, "https://"), User: "root", Password: "pw", Database: "db1",
		TLS: &tls.Config{RootCAs: s.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs}, MaxRecvSize: 1 << 16})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func searchResults(scores []float32, ids []int64, topks []int64) []byte {
	var e pw.Encoder
	e.Message(2, func(r *pw.Encoder) {
		r.Int64(1, int64(len(topks)))
		r.PackedFloats(4, scores)
		r.Message(5, func(i *pw.Encoder) { i.Message(1, func(l *pw.Encoder) { l.PackedInt64s(1, ids) }) })
		r.PackedInt64s(6, topks)
	})
	return e.Buf
}

func TestSearchResults(t *testing.T) {
	var header http.Header
	var resp []byte
	c := fakeServer(t, func(method string, body []byte) []byte { return resp }, &header)
	vecs := [][]float32{{1}, {2}}
	resp = searchResults([]float32{0.9, 0.8, 0.7}, []int64{1, 2, 3}, []int64{2, 1})
	hits, err := c.Search(t.Context(), "c", Search{Vectors: vecs, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || len(hits[0]) != 2 || hits[1][0].ID != int64(3) || hits[0][1].Score != 0.8 {
		t.Errorf("hits = %+v", hits)
	}
	if got := header.Get("Authorization"); got != base64.StdEncoding.EncodeToString([]byte("root:pw")) {
		t.Errorf("authorization = %q", got)
	}
	if header.Get("Dbname") != "db1" {
		t.Errorf("dbname = %q", header.Get("Dbname"))
	}
	for name, bad := range map[string][]byte{
		"counts overrun":   searchResults([]float32{0.9}, []int64{1}, []int64{2, 1}),
		"ids short":        searchResults([]float32{0.9, 0.8}, []int64{1}, []int64{1, 1}),
		"garbage":          {0xff, 0xff},
		"both kinds of id": append(searchResults(nil, nil, nil), 0x12, 0x06, 0x2a, 0x04, 0x12, 0x02, 0x0a, 0x00),
	} {
		resp = bad
		if _, err := c.Search(t.Context(), "c", Search{Vectors: vecs, Limit: 2}); !errors.Is(err, pw.ErrMalformed) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	// A status that is not success is the error.
	var e pw.Encoder
	e.Message(1, func(s *pw.Encoder) {
		s.String(2, "collection not found[collection=c]")
		s.Int64(3, 100)
	})
	resp = e.Buf
	if _, err := c.Search(t.Context(), "c", Search{Vectors: vecs, Limit: 2}); !IsNotFound(err) || !strings.Contains(err.Error(), "collection not found") {
		t.Errorf("err = %v", err)
	}
	if _, err := c.Search(t.Context(), "c", Search{Limit: 2}); err == nil {
		t.Error("no vectors")
	}
}

func FuzzDecodeColumn(f *testing.F) {
	for _, c := range []Column{
		{Name: "a", Type: Array, ElementType: Int64, Values: []any{[]int64{1, 2}}},
		{Name: "v", Type: FloatVector, Dim: 2, Values: [][]float32{{1, 2}}},
		SparseVectorColumn("sv", []SparseVector{{Indices: []uint32{3}, Values: []float32{1}}}),
		VarCharColumn("s", []string{"x"}),
	} {
		var e pw.Encoder
		encodeColumn(&e, &c)
		f.Add(e.Buf[2:])
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := decodeColumn(b)
		if err != nil {
			return
		}
		for i := range c.Len() + 1 {
			c.Value(i)
		}
		rs := ResultSet{Columns: []Column{c}}
		for i := range rs.Len() {
			rs.Row(i)
		}
	})
}

func FuzzParseConfig(f *testing.F) {
	f.Add("milvus://u:p@h:1/db?token=x&tls=insecure")
	f.Add("milvuss://[::1]")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err != nil {
			if c != nil {
				t.Fatal("config with error")
			}
			return
		}
		if _, err := NewClient(*c); err != nil {
			t.Fatal(err)
		}
	})
}
