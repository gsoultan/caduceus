// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"testing"
	"time"
)

// memConn serves bytes from memory.
type memConn struct {
	net.Conn
	r *bytes.Reader
}

func (c *memConn) Read(b []byte) (int, error) { return c.r.Read(b) }

// customerColumns are those of the live benchmarks' table: INT, VARCHAR(64),
// DATETIME(6) and DOUBLE.
var customerColumns = []Column{
	{Name: "id", Type: typeLong, Flags: flagNotNull},
	{Name: "name", Type: typeVarString, Collation: 255, Flags: flagNotNull},
	{Name: "created", Type: typeDateTime, Decimals: 6, Flags: flagNotNull},
	{Name: "amount", Type: typeDouble, Flags: flagNotNull},
}

// customerRows is n rows of customerColumns as packets, text or binary, and
// the EOF after them, packet sequence numbers from 0.
func customerRows(n int, binaryRows bool) []byte {
	var out []byte
	seq := byte(0)
	packet := func(p []byte) {
		out = append(out, byte(len(p)), byte(len(p)>>8), byte(len(p)>>16), seq)
		out = append(out, p...)
		seq++
	}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for i := 1; i <= n; i++ {
		name := fmt.Sprintf("customer-%d", i)
		created := at.Add(time.Duration(i) * time.Microsecond)
		amount := float64(i) + 0.5
		var p []byte
		if binaryRows {
			p = append(p, headerOK, 0)
			p = binary.LittleEndian.AppendUint32(p, uint32(i))
			p = append(append(p, byte(len(name))), name...)
			p = appendDateTime(p, created)
			p = binary.LittleEndian.AppendUint64(p, math.Float64bits(amount))
		} else {
			for _, v := range []string{fmt.Sprint(i), name, created.Format("2006-01-02 15:04:05.000000"), fmt.Sprint(amount)} {
				p = append(append(p, byte(len(v))), v...)
			}
		}
		packet(p)
	}
	packet([]byte{headerEOF, 0, 0, 0x02, 0})
	return out
}

func benchmarkDecodeRows(b *testing.B, binaryRows bool) {
	stream := customerRows(1000, binaryRows)
	src := bytes.NewReader(stream)
	c := &Conn{netConn: &memConn{r: src}, rbuf: make([]byte, 64<<10), location: time.UTC, maxPacket: 1 << 24}
	var (
		id     int64
		name   string
		at     time.Time
		amount float64
	)
	b.ReportAllocs()
	b.SetBytes(int64(len(stream)))
	for b.Loop() {
		src.Reset(stream)
		c.r, c.w, c.seq = 0, 0, 0
		r := &Rows{c: c, columns: customerColumns, binary: binaryRows}
		r.values = r.inline[:len(customerColumns)]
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
	if id != 1000 || name != "customer-1000" || amount != 1000.5 || at.Nanosecond() != 1000000 {
		b.Fatal(id, name, at, amount)
	}
}

// BenchmarkDecodeRows1000 is the client's share of reading 1,000 rows, with
// no network: the packets come from memory.
func BenchmarkDecodeRows1000Text(b *testing.B)   { benchmarkDecodeRows(b, false) }
func BenchmarkDecodeRows1000Binary(b *testing.B) { benchmarkDecodeRows(b, true) }

// TestDaysFromCivil checks the day count against the time package's for the
// first and last days of every month of every year MySQL holds, 0 to 9999.
func TestDaysFromCivil(t *testing.T) {
	for year := 0; year <= 9999; year++ {
		for month := 1; month <= 12; month++ {
			last := time.Date(year, time.Month(month)+1, 0, 0, 0, 0, 0, time.UTC).Day()
			for _, day := range []int{1, last} {
				want := time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC).Unix() / 86400
				if year < 1970 && time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC).Unix()%86400 != 0 {
					t.Fatal("not midnight")
				}
				if got := daysFromCivil(year, month, day); got != want {
					t.Fatalf("%04d-%02d-%02d: got %d, want %d", year, month, day, got, want)
				}
			}
		}
	}
}

// TestParseDateTimeMatchesTime checks the text DATETIME reader against
// time.Parse, and that it refuses what is not a date.
func TestParseDateTimeMatchesTime(t *testing.T) {
	for _, s := range []string{
		"2026-01-02", "0000-01-01", "9999-12-31 23:59:59", "2024-02-29 12:34:56.7",
		"1969-12-31 23:59:59.999999", "2026-06-15 01:02:03.000001", "1000-03-01 00:00:00.123",
		"2026-01-02 03:04:05.", "0001-01-01 00:00:00.000000000",
	} {
		got, err := parseDateTime([]byte(s), time.UTC)
		if err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		layout := "2006-01-02 15:04:05.999999999"
		if len(s) == 10 {
			layout = "2006-01-02"
		}
		want, perr := time.Parse(layout, s)
		if perr != nil && s != "2026-01-02 03:04:05." && s != "0000-01-01" {
			t.Fatalf("%s: %v", s, perr)
		}
		if perr == nil && !got.Equal(want) {
			t.Errorf("%s: got %v, want %v", s, got, want)
		}
	}
	for _, s := range []string{"2026-01-0x", "2026-0/-02", "2026:01-02", "2026-01-02 03:04:0:", "2026-01-02 03:04:05,1", "2026-01-02 03:04:05.12a", "/026-01-02", "2026-01-02 03:0 :05"} {
		if _, err := parseDateTime([]byte(s), time.UTC); err == nil {
			t.Errorf("%s was read", s)
		}
	}
}
