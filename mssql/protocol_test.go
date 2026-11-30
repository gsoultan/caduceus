// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"bytes"
	"encoding/binary"
	"io"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"
)

func TestDecimalText(t *testing.T) {
	for _, tc := range []struct {
		digits string
		scale  int
		want   string
	}{
		{"0", 2, "0.00"}, {"5", 3, "0.005"}, {"-125", 2, "-1.25"}, {"12340", 0, "12340"},
		{"99999999999999999999999999999999999999", 10, "9999999999999999999999999999.9999999999"},
		{"-18446744073709551616", 0, "-18446744073709551616"},
		{"10000000000000000000", 19, "1.0000000000000000000"},
	} {
		n, _ := new(big.Int).SetString(tc.digits, 10)
		v := []byte{1}
		if n.Sign() < 0 {
			v[0] = 0
		}
		mag := new(big.Int).Abs(n).Bytes()
		le := make([]byte, 16)
		for i, b := range mag {
			le[len(mag)-1-i] = b
		}
		v = append(v, le...)
		got, ok := appendDecimal(nil, v, tc.scale)
		if !ok || string(got) != tc.want {
			t.Errorf("%s scale %d: got %q", tc.digits, tc.scale, got)
		}
	}
	if _, ok := appendDecimal(nil, []byte{1}, 0); ok {
		t.Error("a decimal of no digits was read")
	}
}

func TestScaledInt(t *testing.T) {
	if n, ok := scaledInt(false, 0, 4200, 2); !ok || n != 42 {
		t.Errorf("got %d %v", n, ok)
	}
	if _, ok := scaledInt(false, 0, 4201, 2); ok {
		t.Error("42.01 read as an integer")
	}
	if n, ok := scaledInt(true, 0, 1<<63, 0); !ok || n != -1<<63 {
		t.Errorf("got %d %v", n, ok)
	}
	if _, ok := scaledInt(false, 0, 1<<63, 0); ok {
		t.Error("2^63 read as an int64")
	}
}

func TestDateTime2RoundTrip(t *testing.T) {
	berlin, _ := time.LoadLocation("Europe/Berlin")
	for _, tm := range []time.Time{
		time.Date(2024, 2, 29, 23, 59, 59, 999999900, time.UTC),
		time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 999999900, time.UTC),
		time.Date(1969, 12, 31, 12, 0, 0, 100, time.UTC),
	} {
		for _, loc := range []*time.Location{time.UTC, berlin} {
			b := appendDateTime2(nil, tm, loc)
			got, ok := decodeTime(&Column{kind: kindDateTime2, Scale: 7}, b, loc)
			if !ok || !got.Equal(tm.Truncate(100)) {
				t.Errorf("%v in %v: got %v %v", tm, loc, got, ok)
			}
		}
	}
}

func TestUTF16(t *testing.T) {
	for _, s := range []string{"", "ascii", "héllo", "日本語", "𝄞 clef", strings.Repeat("ü", 300)} {
		b := appendUCS2(nil, s)
		if len(b) != 2*ucs2Len(s) {
			t.Errorf("%q: %d bytes for %d units", s, len(b), ucs2Len(s))
		}
		if got := decodeUTF16(b); got != s {
			t.Errorf("%q read back as %q", s, got)
		}
	}
}

func TestCodePages(t *testing.T) {
	latin := parseCollation([]byte{0x09, 0x04, 0xd0, 0x00, 0x34})
	got, err := decodeChar([]byte{'c', 'a', 'f', 0xe9, ' ', 0x80}, latin)
	if err != nil || string(got) != "café €" {
		t.Errorf("got %q %v", got, err)
	}
	utf8 := collation{lcid: 0x409, flags: 0x40}
	if _, err := decodeChar([]byte{0xff}, utf8); err == nil {
		t.Error("invalid UTF-8 was read")
	}
	japanese := collation{lcid: 0x411}
	if _, err := decodeChar([]byte{0x82, 0xa0}, japanese); err == nil {
		t.Error("a code page the driver does not read was read")
	}
	if got, err := decodeChar([]byte("plain"), japanese); err != nil || string(got) != "plain" {
		t.Error("ASCII is ASCII in every code page")
	}
}

func TestBindDecl(t *testing.T) {
	var b binder
	err := b.bind([]any{1, "x", 2.5, true, nil, []byte{1}, time.Now(), uint64(1 << 63), NamedArg{Name: "id", Value: int32(3)}}, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	want := "@p1 bigint,@p2 nvarchar(4000),@p3 float,@p4 bit,@p5 nvarchar(4000),@p6 varbinary(8000),@p7 datetime2(7),@p8 decimal(20,0),@id int"
	if string(b.decl) != want {
		t.Errorf("got %s", b.decl)
	}
	if err := b.bind([]any{struct{}{}}, time.UTC); err == nil {
		t.Error("a struct was bound")
	}
	if err := b.bind([]any{NamedArg{Name: "a b"}}, time.UTC); err == nil {
		t.Error("a name with a space was bound")
	}
	if err := b.bind([]any{strings.Repeat("x", 4001)}, time.UTC); err != nil || !strings.HasSuffix(string(b.decl), "nvarchar(max)") {
		t.Errorf("got %s %v", b.decl, err)
	}
}

// replyConn serves one reply, framed in packets, and then EOF.
type replyConn struct {
	net.Conn
	r io.Reader
}

func (c *replyConn) Read(b []byte) (int, error)       { return c.r.Read(b) }
func (c *replyConn) Write(b []byte) (int, error)      { return len(b), nil }
func (c *replyConn) Close() error                     { return nil }
func (c *replyConn) SetDeadline(time.Time) error      { return nil }
func (c *replyConn) SetReadDeadline(time.Time) error  { return nil }
func (c *replyConn) SetWriteDeadline(time.Time) error { return nil }

func frame(payload []byte, size int) []byte {
	var out []byte
	for id := 1; ; id++ {
		n := min(len(payload), size-headerSize)
		status := byte(0)
		if n == len(payload) {
			status = statusEOM
		}
		h := make([]byte, headerSize)
		putHeader(h, packetReply, status, headerSize+n, byte(id))
		out = append(append(out, h...), payload[:n]...)
		payload = payload[n:]
		if status == statusEOM {
			return out
		}
	}
}

func fakeConn(reply []byte) *Conn {
	nc := &replyConn{r: bytes.NewReader(frame(reply, 512))}
	return &Conn{netConn: nc, raw: nc, config: &Config{}, in: make([]byte, 1024), buf: make([]byte, 256),
		packetSize: 512, location: time.UTC, maxValue: 1 << 20, cache: newStatementCache(4)}
}

// sampleReply is a result of an int, an nvarchar(max) and a nullable
// decimal, two rows, and a DONE.
func sampleReply() []byte {
	b := []byte{tokenColMetadata, 3, 0}
	col := func(flags uint16, typeInfo ...byte) {
		b = binary.LittleEndian.AppendUint32(b, 0)
		b = binary.LittleEndian.AppendUint16(b, flags)
		b = append(b, typeInfo...)
		b = append(b, 1, 'x', 0)
	}
	col(0, typeInt4)
	col(1, typeNVarChar, 0xff, 0xff, 0, 0, 0, 0, 0)
	col(1, typeDecimalN, 5, 9, 2)
	for _, name := range []string{"é", ""} {
		b = append(b, tokenRow, 7, 0, 0, 0)
		u := appendUCS2(nil, name)
		b = binary.LittleEndian.AppendUint64(b, uint64(len(u)))
		if len(u) > 0 {
			b = binary.LittleEndian.AppendUint32(b, uint32(len(u)))
			b = append(b, u...)
		}
		b = binary.LittleEndian.AppendUint32(b, 0)
		b = append(b, 5, 1, 0x39, 0x30, 0, 0)
	}
	b = append(b, tokenNBCRow, 0b110, 8, 0, 0, 0)
	b = append(b, tokenDone, 0x10, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0)
	return b
}

func readAll(c *Conn) (rows [][]string, err error) {
	c.open = true
	c.beginReply()
	r := &Rows{c: c}
	t, err := c.advance()
	if err != nil || t != tokenColMetadata {
		return nil, err
	}
	if err := r.begin(nil); err != nil {
		return nil, err
	}
	for {
		for r.Next() {
			var row []string
			for i := range r.Columns() {
				var s *string
				if err := r.ScanColumn(i, &s); err != nil {
					row = append(row, "!"+err.Error())
				} else if s == nil {
					row = append(row, "NULL")
				} else {
					row = append(row, *s)
				}
			}
			rows = append(rows, row)
		}
		if !r.NextResultSet() {
			break
		}
	}
	return rows, r.Close()
}

func TestReadReply(t *testing.T) {
	rows, err := readAll(fakeConn(sampleReply()))
	if err != nil {
		t.Fatal(err)
	}
	got := ""
	for _, row := range rows {
		got += strings.Join(row, "|") + ";"
	}
	if got != "7|é|123.45;7||123.45;8|NULL|NULL;" {
		t.Fatalf("got %s", got)
	}
}

func FuzzReadReply(f *testing.F) {
	f.Add(sampleReply())
	f.Add([]byte{tokenColMetadata, 0xff, 0xff, tokenDone, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, reply []byte) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = readAll(fakeConn(reply))
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("hung")
		}
	})
}

func FuzzParseConfig(f *testing.F) {
	f.Add("sqlserver://sa:pw@db:1433?database=x&encrypt=true")
	f.Add("server=db,1433;user id=sa;password=a;b;database=x")
	f.Fuzz(func(t *testing.T, s string) {
		_, _ = ParseConfig(s)
	})
}
