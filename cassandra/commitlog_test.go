// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/gsoultan/caduceus/cdc"
)

// Mutations Cassandra 5.0 wrote for a table
//
//	CREATE TABLE t (id int, ck text, v text, n bigint, l list<int>,
//		s set<text>, m map<text, int>, PRIMARY KEY (id, ck)) WITH cdc = true
//
// for an INSERT of every column, an UPDATE of v, and a DELETE of the row.
var fixtureMutations = []string{
	"01da242240efbb11f19084576b7ac2b4cb040000000110fd417fe604bbfff01511de480005016e0176016c016d017301640001610108000000000000002a080568656c6c6f0000020810da3a6960efbb11f19084576b7ac2b4cb04000000010810da3a696aefbb11f19084576b7ac2b4cb040000000200000108016b04000000010000010c017801",
	"01da242240efbb11f19084576b7ac2b4cb040000000110fd417fe6050f310000010176012000016100000362796501",
	"01da242240efbb11f19084576b7ac2b4cb040000000110fd417fe6051d13f01511de4800000130000161000001",
}

func fixtureSchema(t testing.TB) clSchema {
	id, _ := ParseUUID("da242240-efbb-11f1-9084-576b7ac2b4cb")
	table := &clTable{id: id, keyspace: "ks", name: "t", cdc: true, columns: map[string]*clColumn{}}
	col := func(name, typ string) *clColumn {
		c, err := newColumn(name, typ, "ks", nil)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	table.partition = []*clColumn{col("id", "int")}
	table.clustering = []*clColumn{col("ck", "text")}
	for _, c := range [][2]string{{"v", "text"}, {"n", "bigint"}, {"l", "list<int>"}, {"s", "set<text>"}, {"m", "map<text, int>"}} {
		table.columns[c[0]] = col(c[0], c[1])
	}
	return clSchema{id: table}
}

func TestDecodeMutation(t *testing.T) {
	schema := fixtureSchema(t)
	src := &CommitLogSource{match: func(*clTable) bool { return true }}
	for i, h := range fixtureMutations {
		b, _ := hex.DecodeString(h)
		updates, unknown, err := decodeMutation(b, schema)
		if err != nil || unknown != nil || len(updates) != 1 {
			t.Fatalf("mutation %d: %v %v %d", i, err, unknown, len(updates))
		}
		if err := src.changes(&updates[0], "tx"); err != nil {
			t.Fatal(err)
		}
	}
	key := map[string]any{"id": int32(1), "ck": "a"}
	want := []cdc.Change{
		{Op: cdc.Insert, Key: key, After: map[string]any{
			"v": "hello", "n": int64(42), "l": []any{int32(1), int32(2)}, "s": []any{"x"}, "m": map[any]any{"k": int32(1)},
		}},
		{Op: cdc.Update, Key: key, After: map[string]any{"v": "bye"}},
		{Op: cdc.Delete, Key: key},
	}
	if len(src.pending) != len(want) {
		t.Fatalf("%d changes", len(src.pending))
	}
	for i, c := range src.pending {
		w := want[i]
		if c.Op != w.Op || !reflect.DeepEqual(c.Key, w.Key) || !reflect.DeepEqual(c.After, w.After) || len(c.Removed) != 0 {
			t.Errorf("change %d: %+v", i, c)
		}
		if c.Table != (cdc.Table{Database: "ks", Table: "t"}) || c.Committed.Year() != 2026 {
			t.Errorf("change %d: %v %v", i, c.Table, c.Committed)
		}
	}
	// A table the schema does not have is reported by its id.
	b, _ := hex.DecodeString(fixtureMutations[0])
	if _, unknown, err := decodeMutation(b, clSchema{}); err != nil || unknown == nil || unknown.String() != "da242240-efbb-11f1-9084-576b7ac2b4cb" {
		t.Errorf("unknown table: %v %v", unknown, err)
	}
}

func TestColumnTypes(t *testing.T) {
	udts := map[string][2][]string{"ks.addr": {{"street", "zip"}, {"text", "int"}}}
	for _, tc := range []struct {
		typ     string
		want    string
		complex bool
		fixed   int
	}{
		{"int", "int", false, 4},
		{"text", "text", false, -1},
		{"date", "date", false, -1},
		{"timeuuid", "timeuuid", false, 16},
		{"list<int>", "list<int>", true, -1},
		{"frozen<list<int>>", "list<int>", false, -1},
		{"map<text, frozen<list<int>>>", "map<text, list<int>>", true, -1},
		{"set<frozen<addr>>", "set<ks.addr>", true, -1},
		{"addr", "ks.addr", true, -1},
		{"frozen<addr>", "ks.addr", false, -1},
		{"tuple<int, text>", "tuple<int, text>", false, -1},
		{"vector<float, 3>", "vector<float, 3>", false, 12},
		{"vector<text, 2>", "vector<text, 2>", false, -1},
		{"'org.apache.cassandra.db.marshal.DurationType'", "duration", false, -1},
	} {
		c, err := newColumn("c", tc.typ, "ks", udts)
		if err != nil {
			t.Errorf("%s: %v", tc.typ, err)
			continue
		}
		if c.typ.String() != tc.want || c.complex != tc.complex || c.fixed != tc.fixed {
			t.Errorf("%s: %s complex=%v fixed=%d", tc.typ, c.typ, c.complex, c.fixed)
		}
	}
	for _, bad := range []string{"", "list<", "map<int>", "nosuchtype", "vector<float, 0>", "frozen<int", "list<int>>"} {
		if _, err := newColumn("c", bad, "ks", udts); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestDecompress(t *testing.T) {
	want := "abcabcabcXYZ"
	lz4 := []byte{0x32, 'a', 'b', 'c', 3, 0, 0x30, 'X', 'Y', 'Z'}
	if got, err := lz4Block(lz4, len(want)); err != nil || string(got) != want {
		t.Errorf("lz4: %q %v", got, err)
	}
	snappy := []byte{12, 0x08, 'a', 'b', 'c', 0x09, 3, 0x08, 'X', 'Y', 'Z'}
	if got, err := snappyBlock(snappy, len(want)); err != nil || string(got) != want {
		t.Errorf("snappy: %q %v", got, err)
	}
	for _, bad := range [][]byte{{0x32, 'a', 'b', 'c', 9, 0}, {0x32, 'a'}, {0xf0}, {0x30, 'a', 'b', 'c'}} {
		if _, err := lz4Block(bad, len(want)); err == nil {
			t.Errorf("lz4 %x decoded", bad)
		}
	}
	if _, err := snappyBlock([]byte{12, 0x09, 3}, len(want)); err == nil {
		t.Error("snappy copy before any output decoded")
	}
}

// buildSegment writes a segment of the given version and id whose sections
// hold the given mutations, as Cassandra would.
func buildSegment(id int64, sections ...[][]byte) []byte {
	b := binary.BigEndian.AppendUint32(nil, 7)
	b = binary.BigEndian.AppendUint64(b, uint64(id))
	params := []byte("{}")
	b = binary.BigEndian.AppendUint16(b, uint16(len(params)))
	b = append(b, params...)
	crc := crcInts(0, 7, uint32(id), uint32(uint64(id)>>32), uint32(len(params)))
	b = binary.BigEndian.AppendUint32(b, crc32.Update(crc, crc32.IEEETable, params))
	for _, muts := range sections {
		marker := len(b)
		b = append(b, make([]byte, 8)...)
		for _, m := range muts {
			b = binary.BigEndian.AppendUint32(b, uint32(len(m)))
			c := crcInts(0, uint32(len(m)))
			b = binary.BigEndian.AppendUint32(b, c)
			b = append(b, m...)
			b = binary.BigEndian.AppendUint32(b, crc32.Update(c, crc32.IEEETable, m))
		}
		binary.BigEndian.PutUint32(b[marker:], uint32(len(b)))
		binary.BigEndian.PutUint32(b[marker+4:], crcInts(0, uint32(id), uint32(uint64(id)>>32), uint32(marker)))
	}
	return append(b, make([]byte, 64)...) // the zeroed tail of a preallocated segment
}

func TestReadSections(t *testing.T) {
	var muts [][]byte
	for _, h := range fixtureMutations {
		b, _ := hex.DecodeString(h)
		muts = append(muts, b)
	}
	seg := buildSegment(42, muts[:2], muts[2:])
	h, err := readSegmentHeader(seg)
	if err != nil || h.id != 42 || h.version != 7 {
		t.Fatalf("%+v %v", h, err)
	}
	var got [][]byte
	var sections []int
	read := func(section int, ms []segmentMutation) error {
		sections = append(sections, section)
		for _, m := range ms {
			got = append(got, m.data)
		}
		return nil
	}
	end, _, err := readSections(h, seg, 0, 0, len(seg), read)
	if err != nil || len(got) != 3 || len(sections) != 2 || end != len(seg)-64 {
		t.Fatalf("%d mutations, sections %v, end %d: %v", len(got), sections, end, err)
	}
	for i := range got {
		if !slices.Equal(got[i], muts[i]) {
			t.Errorf("mutation %d differs", i)
		}
	}
	// Only what the index says is synced is read: up to the first section.
	got, sections = nil, nil
	if end, _, err := readSections(h, seg, 0, 0, sections0End(seg, h), read); err != nil || len(got) != 2 || end != sections0End(seg, h) {
		t.Errorf("synced part: %d %d %v", len(got), end, err)
	}
	// A damaged mutation is an error.
	bad := slices.Clone(seg)
	bad[h.size+8+12] ^= 0xff
	if _, _, err := readSections(h, bad, 0, 0, len(bad), read); err == nil {
		t.Error("a damaged mutation was read")
	}
	if _, err := readSegmentHeader(bad[:10]); err == nil {
		t.Error("a short header was read")
	}
}

func sections0End(seg []byte, h segmentHeader) int {
	return int(binary.BigEndian.Uint32(seg[h.size:]))
}

func TestCommitLogAck(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("CommitLog-7-1.log", "x")
	write("CommitLog-7-1_cdc.idx", "100\nCOMPLETED")
	write("CommitLog-7-2.log", "x")
	write("CommitLog-7-2_cdc.idx", "100")
	write("CommitLog-7-3.log", "x")
	write("CommitLog-7-3_cdc.idx", "100\nCOMPLETED")
	src := &CommitLogSource{opts: CommitLogOptions{Dir: dir, Delete: true}}
	if err := src.Ack(context.Background(), "3:0:0"); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(dir)
	var left []string
	for _, e := range entries {
		left = append(left, e.Name())
	}
	if !slices.Equal(left, []string{"CommitLog-7-2.log", "CommitLog-7-2_cdc.idx", "CommitLog-7-3.log", "CommitLog-7-3_cdc.idx"}) {
		t.Errorf("left %v", left)
	}
	if err := src.Ack(context.Background(), "nonsense"); err == nil {
		t.Error("a malformed position was taken")
	}
}

func FuzzDecodeMutation(f *testing.F) {
	for _, h := range fixtureMutations {
		b, _ := hex.DecodeString(h)
		f.Add(b)
	}
	schema := fixtureSchema(f)
	src := &CommitLogSource{match: func(*clTable) bool { return true }}
	f.Fuzz(func(t *testing.T, b []byte) {
		updates, _, err := decodeMutation(b, schema)
		if err != nil {
			return
		}
		src.pending = src.pending[:0]
		for i := range updates {
			_ = src.changes(&updates[i], "tx")
		}
	})
}

func FuzzReadSections(f *testing.F) {
	b, _ := hex.DecodeString(fixtureMutations[0])
	f.Add(buildSegment(7, [][]byte{b}))
	f.Fuzz(func(t *testing.T, seg []byte) {
		h, err := readSegmentHeader(seg)
		if err != nil {
			return
		}
		_, _, _ = readSections(h, seg, 0, 0, len(seg), func(int, []segmentMutation) error { return nil })
	})
}
