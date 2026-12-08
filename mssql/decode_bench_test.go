// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"
	"unicode/utf16"
)

// customersReply is the reply to SELECT id, name, created, amount FROM a
// table of n rows of int, nvarchar(64), datetime2(6) and float, the columns
// the live benchmarks read, with the DONE that ends it.
func customersReply(n int) []byte {
	b := []byte{tokenColMetadata, 4, 0}
	col := func(name string, typeInfo ...byte) {
		b = binary.LittleEndian.AppendUint32(b, 0)
		b = binary.LittleEndian.AppendUint16(b, 0)
		b = append(b, typeInfo...)
		b = append(b, byte(len(name)))
		b = appendUCS2(b, name)
	}
	col("id", typeInt4)
	col("name", typeNVarChar, 128, 0, 0x09, 0x04, 0xd0, 0x00, 0x34)
	col("created", typeDateTime2N, 6)
	col("amount", typeFlt8)
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for i := 1; i <= n; i++ {
		b = append(b, tokenRow)
		b = binary.LittleEndian.AppendUint32(b, uint32(i))
		name := appendUCS2(nil, fmt.Sprintf("customer-%d", i))
		b = binary.LittleEndian.AppendUint16(b, uint16(len(name)))
		b = append(b, name...)
		dt := appendDateTime2(nil, at.Add(time.Duration(i)*time.Microsecond), time.UTC)
		// appendDateTime2 writes scale 7; the column is scale 6, 8 bytes.
		b = append(b, 8)
		b = append(b, scale6(dt)...)
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(float64(i)+0.5))
	}
	b = append(b, tokenDone, 0x10, 0, 0, 0)
	return binary.LittleEndian.AppendUint64(b, uint64(n))
}

// scale6 turns a datetime2(7), 5 bytes of 100 ns ticks and 3 of days, into a
// datetime2(6), whose 5 bytes count microseconds.
func scale6(dt []byte) []byte {
	ticks := uint64(dt[0]) | uint64(dt[1])<<8 | uint64(dt[2])<<16 | uint64(dt[3])<<24 | uint64(dt[4])<<32
	ticks /= 10
	out := []byte{byte(ticks), byte(ticks >> 8), byte(ticks >> 16), byte(ticks >> 24), byte(ticks >> 32)}
	return append(out, dt[5:8]...)
}

// BenchmarkDecodeRows1000 is the client's share of reading 1,000 rows, with
// no network: the packets come from memory.
func BenchmarkDecodeRows1000(b *testing.B) {
	framed := frame(customersReply(1000), 4096)
	src := bytes.NewReader(framed)
	nc := &replyConn{r: src}
	c := &Conn{netConn: nc, raw: nc, config: &Config{}, in: make([]byte, 8192), buf: make([]byte, inBufferSize),
		packetSize: 4096, location: time.UTC, maxValue: 1 << 20, cache: newStatementCache(4)}
	var (
		id     int64
		name   string
		at     time.Time
		amount float64
	)
	b.ReportAllocs()
	b.SetBytes(int64(len(framed)))
	for b.Loop() {
		src.Reset(framed)
		c.ir, c.iw, c.r, c.w = 0, 0, 0, 0
		c.open = true
		c.beginReply()
		r := &Rows{c: c}
		if t, err := c.advance(); err != nil || t != tokenColMetadata {
			b.Fatal(t, err)
		}
		if err := r.begin(nil); err != nil {
			b.Fatal(err)
		}
		n := 0
		for r.Next() {
			if err := r.Scan(&id, &name, &at, &amount); err != nil {
				b.Fatal(err)
			}
			n++
		}
		if err := r.Err(); err != nil || n != 1000 {
			b.Fatal(n, err)
		}
	}
	if name != "customer-1000" || id != 1000 || amount != 1000.5 {
		b.Fatal(id, name, at, amount)
	}
}

func BenchmarkDecodeUTF16(b *testing.B) {
	for _, s := range []string{"customer-1000", "a somewhat longer ASCII string of text, 64 chars, as names run", "héllo wörld"} {
		u := appendUCS2(nil, s)
		b.Run(fmt.Sprint(len(s)), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if decodeUTF16(u) != s {
					b.Fatal("mismatch")
				}
			}
		})
	}
}

// TestDecodeUTF16MatchesReference checks the word-at-a-time decoder against
// the standard library's on every mix of ASCII, other BMP characters, pairs
// and lone surrogates, at every alignment the fast loop can leave.
func TestDecodeUTF16MatchesReference(t *testing.T) {
	units := []uint16{'a', 'Z', 0x7f, 0x80, 0xe9, 0x7ff, 0x800, 0x65e5, 0xd834, 0xdd1e, 0xdc00, 0xffff}
	reference := func(b []byte) string {
		u := make([]uint16, len(b)/2)
		for i := range u {
			u[i] = binary.LittleEndian.Uint16(b[2*i:])
		}
		return string(utf16.Decode(u))
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		n := rng.IntN(24)
		b := make([]byte, 0, 2*n+1)
		for range n {
			u := uint16('a' + rng.IntN(26))
			if rng.IntN(4) == 0 {
				u = units[rng.IntN(len(units))]
			}
			b = binary.LittleEndian.AppendUint16(b, u)
		}
		if rng.IntN(5) == 0 {
			b = append(b, 'x') // an odd byte, which is dropped
		}
		if got, want := decodeUTF16(b), reference(b); got != want {
			t.Fatalf("% x: got %q, want %q", b, got, want)
		}
	}
}

// TestRowsInPlaceAndAcrossPackets reads rows small packets split at every
// offset, so that some lie whole in the buffer, read in place, and others
// straddle a packet, read the long way, and checks every value either way.
func TestRowsInPlaceAndAcrossPackets(t *testing.T) {
	reply := customersReply(300)
	// An NBCROW after the ROWs: id 7, name NULL, created NULL, amount 1.5.
	done := reply[len(reply)-13:]
	reply = append(reply[:len(reply)-13:len(reply)-13], tokenNBCRow, 0b0110)
	reply = binary.LittleEndian.AppendUint32(reply, 7)
	reply = binary.LittleEndian.AppendUint64(reply, math.Float64bits(1.5))
	reply = append(reply, done...)
	for _, size := range []int{512, 517, 4096} {
		c := fakeConn(nil)
		c.netConn = &replyConn{r: bytes.NewReader(frame(reply, size))}
		c.open = true
		c.beginReply()
		r := &Rows{c: c}
		if tk, err := c.advance(); err != nil || tk != tokenColMetadata {
			t.Fatal(tk, err)
		}
		if err := r.begin(nil); err != nil {
			t.Fatal(err)
		}
		at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		n := 0
		for r.Next() {
			n++
			var (
				id     int64
				name   *string
				when   *time.Time
				amount float64
			)
			if err := r.Scan(&id, &name, &when, &amount); err != nil {
				t.Fatal(err)
			}
			if n == 301 {
				if id != 7 || name != nil || when != nil || amount != 1.5 {
					t.Fatalf("packet size %d, NBCROW: %v %v %v %v", size, id, name, when, amount)
				}
				continue
			}
			wantAt := at.Add(time.Duration(n) * time.Microsecond)
			if id != int64(n) || name == nil || *name != fmt.Sprintf("customer-%d", n) || when == nil || !when.Equal(wantAt) || amount != float64(n)+0.5 {
				t.Fatalf("packet size %d, row %d: %v %v %v %v", size, n, id, name, when, amount)
			}
		}
		if err := r.Err(); err != nil || n != 301 {
			t.Fatalf("packet size %d: %d rows, %v", size, n, err)
		}
	}
}

// FuzzRowsInPlaceMatchLongWay reads a reply framed in large packets, where
// rows are read in place, and in packets of one byte, where every row of more
// than a byte is read the long way, and requires the same rows and the same
// failure from both.
func FuzzRowsInPlaceMatchLongWay(f *testing.F) {
	f.Add(sampleReply())
	f.Add(customersReply(3))
	f.Fuzz(func(t *testing.T, reply []byte) {
		read := func(size int) (string, bool) {
			c := fakeConn(nil)
			c.netConn = &replyConn{r: bytes.NewReader(frame(reply, size))}
			done := make(chan struct{})
			var rows [][]string
			var err error
			go func() {
				defer close(done)
				rows, err = readAll(c)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("hung")
			}
			return fmt.Sprint(rows), err == nil
		}
		big, bigOK := read(1 << 15)
		small, smallOK := read(headerSize + 1)
		if big != small || bigOK != smallOK {
			t.Fatalf("in place: %s %v\nlong way: %s %v", big, bigOK, small, smallOK)
		}
	})
}
