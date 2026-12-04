// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"testing"
	"time"
)

// event builds an event of the given type: the common header, body, and a
// CRC32 when crc is set.
func event(t EventType, logPos uint32, body []byte, crc bool) []byte {
	size := HeaderSize + len(body)
	if crc {
		size += 4
	}
	b := binary.LittleEndian.AppendUint32(nil, 1700000000)
	b = append(b, byte(t))
	b = binary.LittleEndian.AppendUint32(b, 1)
	b = binary.LittleEndian.AppendUint32(b, uint32(size))
	b = binary.LittleEndian.AppendUint32(b, logPos)
	b = binary.LittleEndian.AppendUint16(b, 0)
	b = append(b, body...)
	if crc {
		b = binary.LittleEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
	}
	return b
}

// formatDescription builds MySQL 8's, with CRC32 checksums.
func formatDescription(version string) []byte {
	body := binary.LittleEndian.AppendUint16(nil, 4)
	v := make([]byte, 50)
	copy(v, version)
	body = append(body, v...)
	body = binary.LittleEndian.AppendUint32(body, 0)
	body = append(body, HeaderSize)
	lengths := make([]byte, 41)
	lengths[QueryEventType-1] = 13
	lengths[RotateEventType-1] = 8
	lengths[TableMapEventType-1] = 8
	lengths[WriteRowsEventV2-1] = 10
	lengths[UpdateRowsEventV2-1] = 10
	lengths[DeleteRowsEventV2-1] = 10
	body = append(body, lengths...)
	body = append(body, byte(ChecksumCRC32))
	return event(FormatDescriptionType, 0, body, true)
}

func rotate(file string, pos uint64, crc bool) []byte {
	body := binary.LittleEndian.AppendUint64(nil, pos)
	return event(RotateEventType, 0, append(body, file...), crc)
}

func query(q string, logPos uint32) []byte {
	body := binary.LittleEndian.AppendUint32(nil, 7) // thread
	body = binary.LittleEndian.AppendUint32(body, 0) // exec time
	body = append(body, 3)                           // schema length
	body = binary.LittleEndian.AppendUint16(body, 0) // error code
	body = binary.LittleEndian.AppendUint16(body, 0) // status vars
	body = append(body, "app\x00"...)
	return event(QueryEventType, logPos, append(body, q...), true)
}

// tableMap maps table 42, app.t (id INT, name VARCHAR(20), price
// DECIMAL(10,2)), with the column names.
func tableMap() []byte {
	body := []byte{42, 0, 0, 0, 0, 0, 1, 0}
	body = append(body, 3)
	body = append(body, "app\x00"...)
	body = append(body, 1, 't', 0)
	body = append(body, 3, byte(TypeLong), byte(TypeVarchar), byte(TypeNewDecimal))
	body = append(body, 4, 80, 0, 10, 2) // VARCHAR(20) in utf8mb4, DECIMAL(10,2)
	body = append(body, 0b110)           // nullable: name and price
	names := []byte{2, 'i', 'd', 4, 'n', 'a', 'm', 'e', 5, 'p', 'r', 'i', 'c', 'e'}
	body = append(body, metaColumnName, byte(len(names)))
	body = append(body, names...)
	body = append(body, metaSignedness, 1, 0x80) // id unsigned, price signed
	body = append(body, metaSimplePrimaryKey, 1, 0)
	return event(TableMapEventType, 300, body, true)
}

func writeRows() []byte {
	body := []byte{42, 0, 0, 0, 0, 0, 1, 0, 2, 0}
	body = append(body, 3, 0b111)
	// Row 1: 1, "héllo", 12.34
	body = append(body, 0)
	body = binary.LittleEndian.AppendUint32(body, 1)
	body = append(body, 6)
	body = append(body, "héllo"...)
	body = append(body, 0x80, 0, 0, 12, 34) // DECIMAL(10,2): 8 integer digits in 4 bytes, 2 in 1
	// Row 2: 2, NULL, NULL
	body = append(body, 0b110)
	body = binary.LittleEndian.AppendUint32(body, 2)
	return event(WriteRowsEventV2, 400, body, true)
}

func xid(logPos uint32) []byte {
	return event(XIDEventType, logPos, binary.LittleEndian.AppendUint64(nil, 99), true)
}

func TestDecodeStream(t *testing.T) {
	d := NewDecoder()
	stream := [][]byte{
		rotate("binlog.000007", 4, true),
		formatDescription("8.4.3"),
		query("BEGIN", 200),
		tableMap(),
		writeRows(),
		xid(500),
	}
	var events []Event
	for _, raw := range stream {
		e, err := d.Decode(raw)
		if err != nil {
			t.Fatalf("%v: %v", EventType(raw[4]), err)
		}
		events = append(events, e)
		if _, ok := e.(*RotateEvent); ok {
			if p := d.Position(); p != (Position{"binlog.000007", 4}) {
				t.Fatalf("position after the rotate: %v", p)
			}
		}
		if _, ok := e.(*RowsEvent); ok && d.Position().Pos != 4 {
			t.Fatalf("position moved inside a transaction: %v", d.Position())
		}
	}
	if r := events[0].(*RotateEvent); r.File != "binlog.000007" {
		t.Errorf("rotate file %q: the checksum was not stripped", r.File)
	}
	rows := events[4].(*RowsEvent)
	if rows.Op != Insert || len(rows.Rows) != 2 {
		t.Fatalf("rows: %+v", rows)
	}
	got := fmt.Sprintf("%#v %#v", rows.Rows[0].After, rows.Rows[1].After)
	want := `[]interface {}{0x1, "héllo", "12.34"} []interface {}{0x2, interface {}(nil), interface {}(nil)}`
	if got != want {
		t.Errorf("rows\n got %s\nwant %s", got, want)
	}
	m, ok := rows.Table.Map(rows.Rows[0].After)
	if !ok || m["name"] != "héllo" || rows.Table.PrimaryKey[0] != 0 || !rows.Table.Columns[0].Unsigned {
		t.Errorf("table: %+v %v", rows.Table, m)
	}
	if p := d.Position(); p != (Position{"binlog.000007", 500}) {
		t.Errorf("position after the commit: %v", p)
	}
	if _, ok := d.Table(42); ok {
		t.Error("the table map outlived its transaction")
	}

	// A flipped bit fails the checksum.
	bad := xid(600)
	bad[HeaderSize] ^= 1
	if _, err := d.Decode(bad); !errors.Is(err, ErrChecksum) {
		t.Errorf("corrupt event: %v", err)
	}
	// Rows for a table never mapped.
	if _, err := d.Decode(writeRows()); !errors.Is(err, ErrUnknownTable) {
		t.Errorf("unmapped table: %v", err)
	}
	if _, err := d.Decode(event(TransactionPayloadEvent, 700, []byte{1, 2, 3}, true)); !errors.Is(err, ErrUnsupported) {
		t.Errorf("compressed transaction: %v", err)
	}
}

func TestDecodeWithoutChecksums(t *testing.T) {
	d := NewDecoder()
	fde := formatDescription("8.0.36")
	// Checksum OFF: the algorithm byte says so and the CRC is left zero.
	fde[len(fde)-5] = byte(ChecksumOff)
	copy(fde[len(fde)-4:], []byte{0, 0, 0, 0})
	for _, raw := range [][]byte{rotate("binlog.000001", 4, false), fde, event(XIDEventType, 90, binary.LittleEndian.AppendUint64(nil, 5), false)} {
		if _, err := d.Decode(raw); err != nil {
			t.Fatal(err)
		}
	}
	if p := d.Position(); p != (Position{"binlog.000001", 90}) {
		t.Errorf("position %v", p)
	}
}

func TestDecodeGTIDs(t *testing.T) {
	d := NewDecoder()
	seed, err := ParseGTIDSet("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-4")
	if err != nil {
		t.Fatal(err)
	}
	d.SetGTIDSet(seed)
	sid, _ := parseUUID("3e11fa47-71ca-11e1-9e33-c80aa9429562")
	gtid := append([]byte{1}, sid[:]...)
	gtid = binary.LittleEndian.AppendUint64(gtid, 5)
	for _, raw := range [][]byte{formatDescription("8.4.3"), event(GTIDEventType, 100, gtid, true), query("CREATE TABLE x (a INT)", 200)} {
		e, err := d.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		if g, ok := e.(*GTIDEvent); ok && g.GTID() != "3e11fa47-71ca-11e1-9e33-c80aa9429562:5" {
			t.Errorf("GTID %s", g.GTID())
		}
	}
	if got := d.GTIDSet().String(); got != "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5" {
		t.Errorf("set after DDL: %s", got)
	}

	// MariaDB: a transaction's GTID counts once it commits.
	m := NewDecoder()
	mg := binary.LittleEndian.AppendUint64(nil, 77)
	mg = binary.LittleEndian.AppendUint32(mg, 0)
	mg = append(mg, 0)
	for _, raw := range [][]byte{formatDescription("11.4.2-MariaDB-log"), event(MariaDBGTIDEventType, 100, mg, true)} {
		if _, err := m.Decode(raw); err != nil {
			t.Fatal(err)
		}
	}
	if !m.InTransaction() || !m.GTIDSet().Empty() {
		t.Fatal("GTID counted before its commit")
	}
	if _, err := m.Decode(xid(300)); err != nil {
		t.Fatal(err)
	}
	if got := m.GTIDSet().String(); got != "0-1-77" {
		t.Errorf("MariaDB set %q", got)
	}
}

func TestGTIDSet(t *testing.T) {
	s, err := ParseGTIDSet("3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5:7,\n 3E11FA47-71CA-11E1-9E33-C80AA9429562:6, 00000000-0000-0000-0000-000000000001:3")
	if err != nil {
		t.Fatal(err)
	}
	want := "00000000-0000-0000-0000-000000000001:3,3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7"
	if s.String() != want {
		t.Errorf("got %s, want %s", s, want)
	}
	back, ok := decodeGTIDSet(s.Encode())
	if !ok || back.String() != want {
		t.Errorf("round trip: %v %v", back, ok)
	}
	sid, _ := parseUUID("00000000-0000-0000-0000-000000000001")
	for _, gno := range []int64{1, 5, 2, 4} {
		s.AddMySQL(sid, gno)
	}
	if got := s.String(); got != "00000000-0000-0000-0000-000000000001:1-5,3e11fa47-71ca-11e1-9e33-c80aa9429562:1-7" {
		t.Errorf("after adds: %s", got)
	}
	m, err := ParseGTIDSet("1-2-5,0-1-100")
	if err != nil || m.String() != "0-1-100,1-2-5" || !m.MariaDB() {
		t.Errorf("MariaDB: %v %v", m, err)
	}
	for _, bad := range []string{"x", "3e11fa47-71ca-11e1-9e33-c80aa9429562", "3e11fa47:1", "3e11fa47-71ca-11e1-9e33-c80aa9429562:0", "3e11fa47-71ca-11e1-9e33-c80aa9429562:5-3", "0-1", "0-1-2,0-1-3", "0-1-2' OR 1"} {
		if _, err := ParseGTIDSet(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestDecimal(t *testing.T) {
	cases := []struct {
		b                []byte
		precision, scale int
		want             string
	}{
		// The examples of MySQL's decimal.c.
		{[]byte{0x81, 0x0d, 0xfb, 0x38, 0xd2, 0x04, 0xd2}, 14, 4, "1234567890.1234"},
		{[]byte{0x7e, 0xf2, 0x04, 0xc7, 0x2d, 0xfb, 0x2d}, 14, 4, "-1234567890.1234"},
		{[]byte{0x80, 0x00, 0x00, 0x00, 0x00}, 10, 2, "0.00"},
		{[]byte{0x80, 0x00, 0x05}, 5, 0, "5"},
	}
	for _, tc := range cases {
		v, n, err := decimal(tc.b, tc.precision, tc.scale)
		if err != nil || n != len(tc.b) || v != tc.want {
			t.Errorf("DECIMAL(%d,%d) % x = %v (%d bytes), want %s", tc.precision, tc.scale, tc.b, v, n, tc.want)
		}
	}
}

func TestTemporal(t *testing.T) {
	ym := int64(2024*13 + 2)
	packed := (ym<<5|29)<<17 | (13<<12 | 14<<6 | 15)
	b := binary.BigEndian.AppendUint64(nil, uint64(packed+0x8000000000))[3:]
	b = append(b, 0x01, 0xe2, 0x40) // 123456 microseconds
	if v, n, _ := datetime2(b, 6); v != "2024-02-29 13:14:15.123456" || n != 8 {
		t.Errorf("DATETIME(6): %v %d", v, n)
	}
	if v, _, _ := timestamp2([]byte{0, 0, 0, 0}, 0); v != "0000-00-00 00:00:00" {
		t.Errorf("zero TIMESTAMP: %v", v)
	}
	ts := binary.BigEndian.AppendUint32(nil, uint32(time.Date(2024, 2, 29, 13, 14, 15, 0, time.UTC).Unix()))
	if v, _, _ := timestamp2(append(ts, 12), 2); v != "2024-02-29 13:14:15.12" {
		t.Errorf("TIMESTAMP(2): %v", v)
	}
	if v := formatDate(2024<<9 | 2<<5 | 29); v != "2024-02-29" {
		t.Errorf("DATE: %v", v)
	}
	// TIME(0) 12:34:56 and -00:00:01.
	hms := int64(12<<12 | 34<<6 | 56)
	if v, _, _ := time2(binary.BigEndian.AppendUint32(nil, uint32(hms+0x800000))[1:], 0); v != "12:34:56" {
		t.Errorf("TIME: %v", v)
	}
	if v, _, _ := time2(binary.BigEndian.AppendUint32(nil, uint32(-1+0x800000))[1:], 0); v != "-00:00:01" {
		t.Errorf("negative TIME: %v", v)
	}
}

func TestJSON(t *testing.T) {
	cases := []struct {
		b    []byte
		want string
	}{
		{[]byte{jsonSmallObject, 1, 0, 12, 0, 11, 0, 1, 0, jsonInt16, 1, 0, 'a'}, `{"a": 1}`},
		{[]byte{jsonSmallArray, 2, 0, 10, 0, jsonLiteral, 1, 0, jsonLiteral, 0, 0}, `[true, null]`},
		{[]byte{jsonString, 3, 'a', '"', '\n'}, `"a\"\n"`},
		{[]byte{jsonInt64, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, "-1"},
		{nil, "null"},
	}
	for _, tc := range cases {
		got, err := jsonText(tc.b)
		if err != nil || got != tc.want {
			t.Errorf("% x: %s %v, want %s", tc.b, got, err, tc.want)
		}
	}
	// Nested deeper than any server allows.
	deep := []byte{}
	for range 200 {
		deep = append(deep, jsonSmallArray, 1, 0)
	}
	if _, err := jsonText(deep); err == nil {
		t.Error("unbounded nesting decoded")
	}
}

func TestPosition(t *testing.T) {
	p, err := ParsePosition("mysql-bin.000003:1234")
	if err != nil || p != (Position{"mysql-bin.000003", 1234}) || p.String() != "mysql-bin.000003:1234" {
		t.Errorf("%v %v", p, err)
	}
	if _, err := ParsePosition("nope"); err == nil {
		t.Error("parsed a position without an offset")
	}
}

func FuzzDecode(f *testing.F) {
	for _, seed := range [][]byte{tableMap(), writeRows(), query("BEGIN", 1), xid(2), rotate("b.1", 4, true)} {
		f.Add(seed)
	}
	fde := formatDescription("8.4.3")
	f.Fuzz(func(t *testing.T, raw []byte) {
		d := NewDecoder()
		if _, err := d.Decode(fde); err != nil {
			t.Fatal(err)
		}
		// Every event checks out against its CRC; fix it so that the
		// fuzzer reaches the parsers behind it.
		if len(raw) >= HeaderSize+4 {
			binary.LittleEndian.PutUint32(raw[9:], uint32(len(raw)))
			binary.LittleEndian.PutUint32(raw[len(raw)-4:], crc32.ChecksumIEEE(raw[:len(raw)-4]))
		}
		_, _ = d.Decode(tableMap())
		_, _ = d.Decode(raw)
	})
}

// An array whose entries all point at one subarray, nested, would expand
// without end; the decoder stops it.
func TestJSONExpansion(t *testing.T) {
	// Each level: a small array of 255 entries, every one at the offset of
	// the level below, which starts right after the entries.
	inner := []byte{jsonLiteral, 1}
	for range 6 {
		header := 4 + 255*3
		size := header + len(inner) - 1
		level := []byte{255, 0, byte(size), byte(size >> 8)}
		for range 255 {
			level = append(level, inner[0], byte(header), byte(header>>8))
		}
		level = append(level, inner[1:]...)
		inner = append([]byte{jsonSmallArray}, level...)
		if len(inner) > 60000 {
			break
		}
	}
	if _, err := jsonText(inner); err == nil {
		t.Error("an exponential expansion decoded")
	}
}
