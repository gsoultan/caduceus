// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gsoultan/caduceus/internal/lz4"
)

// buildCompressedSegment builds an LZ4-compressed segment as Cassandra
// writes one, a section per sync, and returns it with each section's end in
// the file and, as the CDC index counts it, uncompressed.
func buildCompressedSegment(id int64, sections ...[][]byte) (seg []byte, fileEnds, uncompressedEnds []int) {
	b := binary.BigEndian.AppendUint32(nil, 7)
	b = binary.BigEndian.AppendUint64(b, uint64(id))
	params := []byte(`{"compressionClass":"org.apache.cassandra.io.compress.LZ4Compressor","compressionParameters":{}}`)
	b = binary.BigEndian.AppendUint16(b, uint16(len(params)))
	b = append(b, params...)
	crc := crcInts(0, 7, uint32(id), uint32(uint64(id)>>32), uint32(len(params)))
	b = binary.BigEndian.AppendUint32(b, crc32.Update(crc, crc32.IEEETable, params))
	upos := len(b)
	for _, muts := range sections {
		var content []byte
		for _, m := range muts {
			content = binary.BigEndian.AppendUint32(content, uint32(len(m)))
			c := crcInts(0, uint32(len(m)))
			content = binary.BigEndian.AppendUint32(content, c)
			content = append(content, m...)
			content = binary.BigEndian.AppendUint32(content, crc32.Update(c, crc32.IEEETable, m))
		}
		body := binary.BigEndian.AppendUint32(nil, uint32(len(content)))
		body = binary.LittleEndian.AppendUint32(body, uint32(len(content)))
		body = lz4.Encode(body, content)
		marker := len(b)
		b = binary.BigEndian.AppendUint32(b, uint32(marker+8+len(body)))
		b = binary.BigEndian.AppendUint32(b, crcInts(0, uint32(id), uint32(uint64(id)>>32), uint32(marker)))
		b = append(b, body...)
		upos += 8 + len(content)
		fileEnds = append(fileEnds, len(b))
		uncompressedEnds = append(uncompressedEnds, upos)
	}
	return b, fileEnds, uncompressedEnds
}

// A compressed segment's CDC index counts uncompressed bytes, so it runs
// ahead of the file. The source reads what the file holds, takes only the
// sections the index says are synced, and reads the rest as it is written.
func TestCommitLogCompressedSegmentGrows(t *testing.T) {
	var muts [][]byte
	for _, h := range fixtureMutations {
		b, _ := hex.DecodeString(h)
		muts = append(muts, b)
	}
	if len(muts) < 3 {
		t.Fatalf("%d fixture mutations", len(muts))
	}
	seg, fileEnds, uEnds := buildCompressedSegment(42, muts[:1], muts[1:2], muts[2:])
	if uEnds[0] <= fileEnds[0] {
		t.Fatalf("the index (%d) should run ahead of the file (%d)", uEnds[0], fileEnds[0])
	}
	dir := t.TempDir()
	log, idx := filepath.Join(dir, "CommitLog-7-42.log"), filepath.Join(dir, "CommitLog-7-42_cdc.idx")
	write := func(name string, b []byte) {
		t.Helper()
		if err := os.WriteFile(name, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	src := &CommitLogSource{opts: CommitLogOptions{Dir: dir}, schema: fixtureSchema(t), match: func(*clTable) bool { return true }}
	defer src.Close(context.Background())
	// sections reads all there is and returns the sections the changes so
	// far came from.
	sections := func() []string {
		t.Helper()
		for range 10 {
			progressed, err := src.read(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if !progressed {
				break
			}
		}
		var out []string
		for _, c := range src.pending {
			if c.Position == "" {
				continue
			}
			parts := strings.Split(string(c.Position), ":")
			if len(out) == 0 || out[len(out)-1] != parts[1] {
				out = append(out, parts[1])
			}
		}
		return out
	}
	write(log, seg[:fileEnds[0]])
	write(idx, []byte(fmt.Sprint(uEnds[0])))
	if got := sections(); len(got) != 1 {
		t.Fatalf("after the first sync: sections %v", got)
	}
	// Two more sections are written, and only the first of them synced.
	write(log, seg)
	write(idx, []byte(fmt.Sprint(uEnds[1])))
	if got := sections(); len(got) != 2 {
		t.Fatalf("after the second sync: sections %v", got)
	}
	write(idx, []byte(fmt.Sprintf("%d\nCOMPLETED", uEnds[2])))
	if got := sections(); len(got) != 3 || !src.done {
		t.Fatalf("after the last sync: sections %v, done %v", got, src.done)
	}
}
