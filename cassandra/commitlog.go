// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"strings"
)

// A commit log segment, as Cassandra 3.0 to 5.0 write them (versions 6 to 8
// of the format):
//
//	header: int version, long id, short n, n bytes of JSON parameters, int CRC
//	then sections, each a sync marker (int offset of the next marker, int
//	CRC of the id and the marker's offset) and the mutations written since
//	the previous sync: int size, int CRC of the size, the mutation, int CRC
//	of the size and the mutation.
//
// A compressed segment's section is the uncompressed length and the
// compressed mutations after the marker; offsets past the header are then
// counted in uncompressed bytes.

const (
	clMinVersion = 6
	clMaxVersion = 8
)

var errSegment = errors.New("cassandra: malformed commit log segment")

// segmentHeader is a segment's header.
type segmentHeader struct {
	version    int
	id         int64
	compressor string // the compression class's simple name, or ""
	size       int    // the header's length in bytes
}

func crcInts(crc uint32, vs ...uint32) uint32 {
	var b [4]byte
	for _, v := range vs {
		binary.BigEndian.PutUint32(b[:], v)
		crc = crc32.Update(crc, crc32.IEEETable, b[:])
	}
	return crc
}

func readSegmentHeader(b []byte) (segmentHeader, error) {
	if len(b) < 18 {
		return segmentHeader{}, io.ErrUnexpectedEOF
	}
	h := segmentHeader{version: int(int32(binary.BigEndian.Uint32(b))), id: int64(binary.BigEndian.Uint64(b[4:]))}
	n := int(binary.BigEndian.Uint16(b[12:]))
	if len(b) < 18+n {
		return segmentHeader{}, io.ErrUnexpectedEOF
	}
	params := b[14 : 14+n]
	crc := crcInts(0, uint32(h.version), uint32(h.id), uint32(uint64(h.id)>>32), uint32(n))
	crc = crc32.Update(crc, crc32.IEEETable, params)
	if crc != binary.BigEndian.Uint32(b[14+n:]) {
		return segmentHeader{}, fmt.Errorf("%w: header checksum", errSegment)
	}
	if h.version < clMinVersion || h.version > clMaxVersion {
		return segmentHeader{}, fmt.Errorf("cassandra: commit log version %d is not supported", h.version)
	}
	h.size = 18 + n
	if n > 0 {
		var p map[string]any
		if err := json.Unmarshal(params, &p); err != nil {
			return segmentHeader{}, fmt.Errorf("%w: parameters: %v", errSegment, err)
		}
		if class, ok := p["compressionClass"].(string); ok {
			h.compressor = class[strings.LastIndexByte(class, '.')+1:]
			switch h.compressor {
			case "LZ4Compressor", "SnappyCompressor", "DeflateCompressor":
			default:
				return segmentHeader{}, fmt.Errorf("cassandra: commit log compression %s is not supported", class)
			}
		}
		if _, ok := p["encCipher"]; ok {
			return segmentHeader{}, errors.New("cassandra: encrypted commit logs are not supported")
		}
	}
	return h, nil
}

// segmentMutation is one mutation of a section and the offset just past it
// in the section's data, uncompressed: with the section's, the position a
// reader resumes from.
type segmentMutation struct {
	data []byte
	end  int
}

// readSections reads the sections of segment b that end at or before limit,
// starting with the one whose marker is at from (0: the first), and calls
// fn with each one's marker offset and mutations. It returns the offset of the marker after
// the last section read, which is where the next read starts.
func readSections(h segmentHeader, b []byte, from, limit int, fn func(int, []segmentMutation) error) (int, error) {
	if from == 0 {
		from = h.size
	}
	limit = min(limit, len(b))
	pos := from
	for pos+8 <= limit {
		next := int(int32(binary.BigEndian.Uint32(b[pos:])))
		if binary.BigEndian.Uint32(b[pos+4:]) != crcInts(0, uint32(h.id), uint32(uint64(h.id)>>32), uint32(pos)) {
			break // a marker not yet written
		}
		if next <= pos+8 || next > limit {
			break // the end of the segment, or a section not yet synced
		}
		data := b[pos+8 : next]
		if h.compressor != "" {
			var err error
			if data, err = uncompress(h.compressor, data); err != nil {
				return pos, fmt.Errorf("%w: section at %d: %v", errSegment, pos, err)
			}
		}
		muts, err := readMutations(data)
		if err != nil {
			return pos, fmt.Errorf("%w: section at %d: %v", errSegment, pos, err)
		}
		if err := fn(pos, muts); err != nil {
			return pos, err
		}
		pos = next
	}
	return pos, nil
}

// readMutations splits a section's data into its mutations.
func readMutations(b []byte) ([]segmentMutation, error) {
	var out []segmentMutation
	for off := 0; off+4 <= len(b); {
		size := int(int32(binary.BigEndian.Uint32(b[off:])))
		if size == 0 {
			break // zeros past the last mutation
		}
		if size < 10 || off+12+size > len(b) {
			return out, fmt.Errorf("invalid mutation size %d at %d", size, off)
		}
		crc := crcInts(0, uint32(size))
		if crc != binary.BigEndian.Uint32(b[off+4:]) {
			return out, fmt.Errorf("mutation size checksum at %d", off)
		}
		data := b[off+8 : off+8+size]
		if crc32.Update(crc, crc32.IEEETable, data) != binary.BigEndian.Uint32(b[off+8+size:]) {
			return out, fmt.Errorf("mutation checksum at %d", off)
		}
		off += 12 + size
		out = append(out, segmentMutation{data: data, end: off})
	}
	return out, nil
}

func uncompress(class string, b []byte) ([]byte, error) {
	if len(b) < 4 {
		return nil, io.ErrUnexpectedEOF
	}
	n := int(int32(binary.BigEndian.Uint32(b)))
	if n < 0 || n > 1<<30 {
		return nil, fmt.Errorf("uncompressed length %d", n)
	}
	b = b[4:]
	switch class {
	case "LZ4Compressor":
		if len(b) < 4 || int(binary.LittleEndian.Uint32(b)) != n {
			return nil, errors.New("lz4 length")
		}
		return lz4Block(b[4:], n)
	case "SnappyCompressor":
		return snappyBlock(b, n)
	default:
		r, err := zlib.NewReader(bytes.NewReader(b))
		if err != nil {
			return nil, err
		}
		out := make([]byte, n)
		if _, err := io.ReadFull(r, out); err != nil {
			return nil, err
		}
		return out, nil
	}
}

// lz4Block decompresses an LZ4 block of n bytes.
func lz4Block(src []byte, n int) ([]byte, error) {
	dst := make([]byte, 0, n)
	bad := errors.New("malformed lz4 block")
	for i := 0; i < len(src); {
		token := src[i]
		i++
		lit := int(token >> 4)
		if lit == 15 {
			for {
				if i >= len(src) {
					return nil, bad
				}
				c := src[i]
				i++
				lit += int(c)
				if c != 255 {
					break
				}
			}
		}
		if lit > len(src)-i || len(dst)+lit > n {
			return nil, bad
		}
		dst = append(dst, src[i:i+lit]...)
		i += lit
		if i == len(src) {
			break // the last sequence has literals only
		}
		if i+2 > len(src) {
			return nil, bad
		}
		offset := int(binary.LittleEndian.Uint16(src[i:]))
		i += 2
		ml := int(token & 15)
		if ml == 15 {
			for {
				if i >= len(src) {
					return nil, bad
				}
				c := src[i]
				i++
				ml += int(c)
				if c != 255 {
					break
				}
			}
		}
		ml += 4
		if offset == 0 || offset > len(dst) || len(dst)+ml > n {
			return nil, bad
		}
		for k := 0; k < ml; k++ { // the match may overlap what it copies
			dst = append(dst, dst[len(dst)-offset])
		}
	}
	if len(dst) != n {
		return nil, bad
	}
	return dst, nil
}

// snappyBlock decompresses a raw Snappy block of n bytes.
func snappyBlock(src []byte, n int) ([]byte, error) {
	bad := errors.New("malformed snappy block")
	r := src
	var size uint64
	for shift := 0; ; shift += 7 {
		if len(r) == 0 || shift > 35 {
			return nil, bad
		}
		c := r[0]
		r = r[1:]
		size |= uint64(c&0x7f) << shift
		if c < 0x80 {
			break
		}
	}
	if int(size) != n {
		return nil, bad
	}
	dst := make([]byte, 0, n)
	for len(r) > 0 {
		tag := r[0]
		r = r[1:]
		var length, offset int
		switch tag & 3 {
		case 0:
			length = int(tag >> 2)
			if length >= 60 {
				k := length - 59
				if len(r) < k {
					return nil, bad
				}
				length = 0
				for j := k - 1; j >= 0; j-- {
					length = length<<8 | int(r[j])
				}
				r = r[k:]
			}
			length++
			if length > len(r) || len(dst)+length > n {
				return nil, bad
			}
			dst = append(dst, r[:length]...)
			r = r[length:]
			continue
		case 1:
			if len(r) < 1 {
				return nil, bad
			}
			length = 4 + int(tag>>2&7)
			offset = int(tag>>5)<<8 | int(r[0])
			r = r[1:]
		case 2:
			if len(r) < 2 {
				return nil, bad
			}
			length = 1 + int(tag>>2)
			offset = int(binary.LittleEndian.Uint16(r))
			r = r[2:]
		case 3:
			if len(r) < 4 {
				return nil, bad
			}
			length = 1 + int(tag>>2)
			offset = int(binary.LittleEndian.Uint32(r))
			r = r[4:]
		}
		if offset <= 0 || offset > len(dst) || len(dst)+length > n {
			return nil, bad
		}
		for k := 0; k < length; k++ {
			dst = append(dst, dst[len(dst)-offset])
		}
	}
	if len(dst) != n {
		return nil, bad
	}
	return dst, nil
}

// clReader reads a mutation; its first error sticks.
type clReader struct {
	b   []byte
	err error
}

func (r *clReader) fail() {
	if r.err == nil {
		r.err = io.ErrUnexpectedEOF
	}
}

func (r *clReader) byte() byte {
	if len(r.b) < 1 {
		r.fail()
		return 0
	}
	c := r.b[0]
	r.b = r.b[1:]
	return c
}

func (r *clReader) take(n int) []byte {
	if n < 0 || n > len(r.b) {
		r.fail()
		r.b = nil
		return nil
	}
	v := r.b[:n:n]
	r.b = r.b[n:]
	return v
}

func (r *clReader) u16() int {
	b := r.take(2)
	if b == nil {
		return 0
	}
	return int(binary.BigEndian.Uint16(b))
}

func (r *clReader) uvint() uint64 {
	vr := vintReader{b: r.b}
	v := vr.unsigned()
	if vr.err {
		r.fail()
		r.b = nil
		return 0
	}
	r.b = vr.b
	return v
}

// count reads an unsigned vint that counts things still to read, each at
// least a byte.
func (r *clReader) count() int {
	v := r.uvint()
	if v > uint64(len(r.b)) {
		r.fail()
		return 0
	}
	return int(v)
}

func (r *clReader) vbytes() []byte {
	v := r.uvint()
	if v > uint64(len(r.b)) {
		r.fail()
		r.b = nil
		return nil
	}
	return r.take(int(v))
}

// value reads a value of a type with the given fixed size, or with its
// length first.
func (r *clReader) value(fixed int) []byte {
	if fixed >= 0 {
		return r.take(fixed)
	}
	return r.vbytes()
}

// The flags of an unfiltered row or marker.
const (
	ufEndOfPartition     = 0x01
	ufIsMarker           = 0x02
	ufHasTimestamp       = 0x04
	ufHasTTL             = 0x08
	ufHasDeletion        = 0x10
	ufHasAllColumns      = 0x20
	ufHasComplexDeletion = 0x40
	ufExtension          = 0x80
)

// The flags of a cell.
const (
	cellDeleted      = 0x01
	cellExpiring     = 0x02
	cellEmptyValue   = 0x04
	cellRowTimestamp = 0x08
	cellRowTTL       = 0x10
)

// The kinds of clustering bound a range tombstone marker has.
const (
	boundExclEnd          = 0
	boundInclStart        = 1
	boundExclEndInclStart = 2
	boundInclEndExclStart = 5
	boundInclEnd          = 6
	boundExclStart        = 7
)

// timestampEpoch is what a mutation's encoding stats count timestamps from:
// 2015-09-22, in microseconds.
const timestampEpoch = 1442880000 * 1_000_000

// clUpdate is a partition's update within a mutation.
type clUpdate struct {
	table      *clTable
	key        []byte
	deletion   int64 // the partition's deletion timestamp, or 0
	static     *clRow
	rows       []clRow
	markers    []clMarker
	maxWritten int64 // the latest timestamp in the update
}

// clRow is a row of an update.
type clRow struct {
	clustering [][]byte
	liveness   int64 // the primary key's timestamp: an INSERT has one
	deletion   int64 // the row's deletion timestamp, or 0
	cells      []clCell
	cleared    []*clColumn // collections replaced or deleted as a whole
}

type clCell struct {
	col       *clColumn
	path      []byte
	value     []byte
	tombstone bool
}

// clMarker is a range tombstone's bound or boundary.
type clMarker struct {
	kind   byte
	values [][]byte
}

// clStats are the minimum values the update's deltas count from; only
// timestamps are kept.
type clStats struct {
	timestamp int64
}

// decodeMutation decodes a mutation into its partitions' updates; a table
// that schema does not have is returned as its id in unknown.
func decodeMutation(b []byte, schema clSchema) (updates []clUpdate, unknown *UUID, err error) {
	r := &clReader{b: b}
	n := r.count()
	for range n {
		var id UUID
		copy(id[:], r.take(16))
		if r.err != nil {
			break
		}
		t := schema[id]
		if t == nil {
			return nil, &id, nil
		}
		u := clUpdate{table: t}
		r.readPartition(&u)
		if r.err != nil {
			break
		}
		updates = append(updates, u)
	}
	if r.err != nil {
		return nil, nil, fmt.Errorf("cassandra: malformed mutation: %w", r.err)
	}
	return updates, nil, nil
}

func (r *clReader) readPartition(u *clUpdate) {
	t := u.table
	u.key = r.vbytes()
	flags := r.byte()
	if flags&0x01 != 0 || r.err != nil { // empty
		return
	}
	hasDeletion, hasStatic, hasEstimate := flags&0x04 != 0, flags&0x08 != 0, flags&0x10 != 0

	var st clStats
	st.timestamp = int64(r.uvint()) + timestampEpoch
	r.uvint() // the minimum local deletion time
	r.uvint() // the minimum TTL
	var statics []*clColumn
	if hasStatic {
		statics = r.columns(t)
	}
	regulars := r.columns(t)
	if hasDeletion {
		u.deletion = r.timestamp(&st)
		r.uvint() // local deletion time
		u.maxWritten = max(u.maxWritten, u.deletion)
	}
	if hasStatic {
		flags := r.byte()
		ext := byte(0)
		if flags&ufExtension != 0 {
			ext = r.byte()
		}
		if ext&0x01 == 0 && r.err == nil {
			r.err = errors.New("static row without its flag")
			return
		}
		row := clRow{}
		r.rowBody(&row, flags, statics, &st, &u.maxWritten)
		u.static = &row
	}
	if hasEstimate {
		r.uvint()
	}
	for r.err == nil {
		flags := r.byte()
		if flags&ufEndOfPartition != 0 {
			return
		}
		if flags&ufExtension != 0 {
			if r.byte()&0x01 != 0 && r.err == nil {
				r.err = errors.New("static row out of place")
				return
			}
		}
		if flags&ufIsMarker != 0 {
			m := clMarker{kind: r.byte()}
			if n := r.u16(); n > 0 {
				m.values = r.clustering(t, n)
			}
			dt := r.timestamp(&st)
			r.uvint()
			if m.kind == boundExclEndInclStart || m.kind == boundInclEndExclStart {
				dt = max(dt, r.timestamp(&st))
				r.uvint()
			}
			u.maxWritten = max(u.maxWritten, dt)
			u.markers = append(u.markers, m)
			continue
		}
		row := clRow{clustering: r.clustering(t, len(t.clustering))}
		r.rowBody(&row, flags, regulars, &st, &u.maxWritten)
		u.rows = append(u.rows, row)
	}
}

func (r *clReader) timestamp(st *clStats) int64 { return int64(r.uvint()) + st.timestamp }

// columns reads a set of columns, named.
func (r *clReader) columns(t *clTable) []*clColumn {
	n := r.count()
	cols := make([]*clColumn, 0, n)
	for range n {
		name := string(r.vbytes())
		if r.err != nil {
			return nil
		}
		c := t.columns[name]
		if c == nil {
			r.err = fmt.Errorf("unknown column %s of %s.%s", name, t.keyspace, t.name)
			return nil
		}
		cols = append(cols, c)
	}
	return cols
}

// clustering reads n clustering values, which carry a header of two bits
// per value for null and empty every 32 values.
func (r *clReader) clustering(t *clTable, n int) [][]byte {
	if n == 0 {
		return nil
	}
	if n > len(t.clustering) {
		r.err = errors.New("too many clustering values")
		return nil
	}
	values := make([][]byte, n)
	var header uint64
	for i := range n {
		if i%32 == 0 {
			header = r.uvint()
		}
		shift := uint(i%32) * 2
		switch {
		case header&(1<<(shift+1)) != 0: // null
		case header&(1<<shift) != 0:
			values[i] = []byte{}
		default:
			values[i] = r.value(t.clustering[i].fixed)
		}
	}
	return values
}

func (r *clReader) rowBody(row *clRow, flags byte, header []*clColumn, st *clStats, latest *int64) {
	var liveness int64
	if flags&ufHasTimestamp != 0 {
		liveness = r.timestamp(st)
		row.liveness = liveness
		*latest = max(*latest, liveness)
		if flags&ufHasTTL != 0 {
			r.uvint() // TTL
			r.uvint() // local expiration time
		}
	}
	if flags&ufHasDeletion != 0 {
		row.deletion = r.timestamp(st)
		r.uvint()
		*latest = max(*latest, row.deletion)
	}
	cols := header
	if flags&ufHasAllColumns == 0 {
		cols = r.subset(header)
	}
	for _, c := range cols {
		if r.err != nil {
			return
		}
		if !c.complex {
			cell := r.cell(c, liveness, st, latest)
			row.cells = append(row.cells, cell)
			continue
		}
		if flags&ufHasComplexDeletion != 0 {
			// Every complex column gets one when any has one; the others'
			// are Long.MIN_VALUE, which is no deletion.
			dt := r.timestamp(st)
			r.uvint()
			if dt != math.MinInt64 {
				row.cleared = append(row.cleared, c)
				*latest = max(*latest, dt)
			}
		}
		n := r.count()
		for range n {
			row.cells = append(row.cells, r.cell(c, liveness, st, latest))
		}
	}
}

// subset reads which of the header's columns a row has: a bitmap of the
// missing ones, or for 64 columns or more their count and then the indexes
// of the present or the missing ones.
func (r *clReader) subset(header []*clColumn) []*clColumn {
	encoded := r.uvint()
	if encoded == 0 {
		return header
	}
	if len(header) < 64 {
		var out []*clColumn
		for i, c := range header {
			if encoded&(1<<uint(i)) == 0 {
				out = append(out, c)
			}
		}
		if encoded>>uint(len(header)) != 0 {
			r.err = errors.New("invalid column subset")
		}
		return out
	}
	missing := int(encoded)
	if missing > len(header) {
		r.err = errors.New("invalid column subset")
		return nil
	}
	present := len(header) - missing
	var out []*clColumn
	if present < len(header)/2 {
		for range present {
			i := r.uvint()
			if i >= uint64(len(header)) {
				r.err = errors.New("invalid column subset")
				return nil
			}
			out = append(out, header[i])
		}
		return out
	}
	skip := make(map[uint64]bool, missing)
	for range missing {
		skip[r.uvint()] = true
	}
	for i, c := range header {
		if !skip[uint64(i)] {
			out = append(out, c)
		}
	}
	return out
}

func (r *clReader) cell(c *clColumn, rowTimestamp int64, st *clStats, latest *int64) clCell {
	flags := r.byte()
	cell := clCell{col: c, tombstone: flags&cellDeleted != 0}
	ts := rowTimestamp
	if flags&cellRowTimestamp == 0 {
		ts = r.timestamp(st)
	}
	*latest = max(*latest, ts)
	if flags&(cellDeleted|cellExpiring) != 0 && flags&cellRowTTL == 0 {
		r.uvint() // local deletion time
	}
	if flags&cellExpiring != 0 && flags&cellRowTTL == 0 {
		r.uvint() // TTL
	}
	if c.complex {
		cell.path = r.vbytes()
	}
	if flags&cellEmptyValue == 0 {
		cell.value = r.value(c.fixed)
	} else if !cell.tombstone {
		cell.value = []byte{}
	}
	return cell
}

// splitKey splits a partition key into its columns' values: one column's
// is the key itself, and several are each a short length, the value and a
// zero byte.
func splitKey(t *clTable, key []byte) ([][]byte, error) {
	if len(t.partition) == 1 {
		return [][]byte{key}, nil
	}
	r := &clReader{b: key}
	out := make([][]byte, len(t.partition))
	for i := range out {
		out[i] = r.take(r.u16())
		r.byte()
	}
	if r.err != nil {
		return nil, fmt.Errorf("cassandra: malformed partition key of %s.%s", t.keyspace, t.name)
	}
	return out, nil
}
