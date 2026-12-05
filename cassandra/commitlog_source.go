// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// CommitLogOptions configures Session.NewCommitLogSource.
type CommitLogOptions struct {
	// Dir is the node's cdc_raw directory (cdc_raw_directory in
	// cassandra.yaml), which the source reads and, with Delete, cleans.
	Dir string
	// Tables are the tables to read, as keyspace.table or keyspace.*, of
	// those WITH cdc = true; empty means all of them. A segment in cdc_raw
	// holds other tables' writes as well, which are skipped.
	Tables []string
	// Resume is a Position the source gave: reading starts after it.
	// Otherwise reading starts with the oldest segment in Dir.
	Resume cdc.Position
	// PollInterval is how long Next sleeps when it has read everything
	// Cassandra has synced; 0 means one second.
	PollInterval time.Duration
	// Delete removes a segment and its index from Dir once Ack is given a
	// position past it. Cassandra stops accepting writes to tables with cdc
	// on when cdc_raw reaches cdc_total_space, so something must remove
	// them.
	Delete bool
}

// CommitLogSource reads Apache Cassandra's change data capture as a
// cdc.Source: the commit log segments that Cassandra 4.0 and later link into
// cdc_raw, each with an index file that says how far it is synced.
//
// It runs where it can read the node's cdc_raw directory, one source per
// node. Every replica of a write logs it, so a cluster's changes are read
// from each node and arrive once per replica: a consumer that needs each
// write once drops the copies, by key and write time.
//
// Each partition's update in a mutation gives its changes in order: a
// partition's deletion is Delete with the partition key, a range deletion
// Delete with the partition key and its clustering bounds as CQL in
// Statement, and a row Insert when the write set its primary key's liveness
// (an INSERT), Update otherwise, or Delete when it deleted the row. After
// holds the columns written and Removed the ones set to null; for a
// collection that is not frozen, After holds the elements the write added,
// or the whole collection when the write replaced it. The commit log has no
// before image. Committed is the write's timestamp. Position, on the last
// change of each mutation, is the segment, the section and the offset; TxID
// is the same for every change of the mutation.
//
// The source uses the session it was made from to read the schema, and
// again when a segment names a table or a column it does not know.
type CommitLogSource struct {
	s       *Session
	opts    CommitLogOptions
	schema  clSchema
	match   func(*clTable) bool
	pending []cdc.Change
	closed  bool

	seg    int64 // the segment being read, 0 for none yet
	file   *os.File
	header segmentHeader
	buf    []byte // the segment's bytes read so far
	from   int    // the next section's marker offset
	ufrom  int    // from, counted in uncompressed bytes
	done   bool   // the segment is complete and read to its end

	skipSection, skipEnd int // what Resume already covers in seg
}

// NewCommitLogSource reads the CDC segments in opts.Dir.
func (s *Session) NewCommitLogSource(ctx context.Context, opts CommitLogOptions) (*CommitLogSource, error) {
	if opts.Dir == "" {
		return nil, errors.New("cassandra: no cdc_raw directory")
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = time.Second
	}
	src := &CommitLogSource{s: s, opts: opts}
	if opts.Resume != "" {
		seg, section, end, err := parseCommitLogPosition(opts.Resume)
		if err != nil {
			return nil, err
		}
		src.seg, src.skipSection, src.skipEnd = seg, section, end
	}
	exact, wild := map[string]bool{}, map[string]bool{}
	for _, name := range opts.Tables {
		ks, table, ok := strings.Cut(name, ".")
		if !ok {
			return nil, fmt.Errorf("cassandra: CDC table %q is not keyspace.table", name)
		}
		if table == "*" {
			wild[ks] = true
		} else {
			exact[name] = true
		}
	}
	src.match = func(t *clTable) bool {
		return t.cdc && (len(opts.Tables) == 0 || wild[t.keyspace] || exact[t.keyspace+"."+t.name])
	}
	var err error
	if src.schema, err = s.loadSchema(ctx); err != nil {
		return nil, err
	}
	for name := range exact {
		var table *clTable
		for _, t := range src.schema {
			if t.keyspace+"."+t.name == name {
				table = t
			}
		}
		if table == nil {
			return nil, fmt.Errorf("cassandra: no table %s", name)
		}
		if !table.cdc {
			return nil, fmt.Errorf("cassandra: table %s does not have cdc on", name)
		}
	}
	return src, nil
}

func parseCommitLogPosition(p cdc.Position) (seg int64, section, end int, err error) {
	parts := strings.Split(string(p), ":")
	if len(parts) == 3 {
		seg, err = strconv.ParseInt(parts[0], 10, 64)
		if err == nil {
			section, err = strconv.Atoi(parts[1])
		}
		if err == nil {
			end, err = strconv.Atoi(parts[2])
		}
		if err == nil && seg > 0 && section >= 0 && end >= 0 {
			return seg, section, end, nil
		}
	}
	return 0, 0, 0, fmt.Errorf("cassandra: invalid commit log position %q", p)
}

func commitLogPosition(seg int64, section, end int) cdc.Position {
	return cdc.Position(strconv.FormatInt(seg, 10) + ":" + strconv.Itoa(section) + ":" + strconv.Itoa(end))
}

// Next returns the next change, waiting for one until ctx ends.
func (src *CommitLogSource) Next(ctx context.Context) (cdc.Change, error) {
	for {
		if src.closed {
			return cdc.Change{}, cdc.ErrClosed
		}
		if len(src.pending) > 0 {
			c := src.pending[0]
			src.pending = src.pending[1:]
			return c, nil
		}
		if err := ctx.Err(); err != nil {
			return cdc.Change{}, err
		}
		progressed, err := src.read(ctx)
		if err != nil {
			return cdc.Change{}, err
		}
		if progressed || len(src.pending) > 0 {
			continue
		}
		t := time.NewTimer(src.opts.PollInterval)
		select {
		case <-ctx.Done():
			t.Stop()
			return cdc.Change{}, ctx.Err()
		case <-t.C:
		}
	}
}

// segments lists the segments in Dir that have an index, by id.
func (src *CommitLogSource) segments() ([]int64, error) {
	entries, err := os.ReadDir(src.opts.Dir)
	if err != nil {
		return nil, err
	}
	var ids []int64
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, "CommitLog-") || !strings.HasSuffix(name, "_cdc.idx") {
			continue
		}
		parts := strings.Split(strings.TrimSuffix(name, "_cdc.idx"), "-")
		if len(parts) != 3 {
			continue
		}
		if id, err := strconv.ParseInt(parts[2], 10, 64); err == nil {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

// index reads how far segment id is synced and whether it is complete.
func (src *CommitLogSource) index(id int64) (int, bool, error) {
	matches, _ := filepath.Glob(filepath.Join(src.opts.Dir, fmt.Sprintf("CommitLog-*-%d_cdc.idx", id)))
	if len(matches) == 0 {
		return 0, false, os.ErrNotExist
	}
	b, err := os.ReadFile(matches[0])
	if err != nil {
		return 0, false, err
	}
	text, complete := strings.CutSuffix(strings.TrimSpace(string(b)), "COMPLETED")
	n, err := strconv.Atoi(strings.TrimSpace(text))
	if err != nil {
		// Cassandra rewrites the index in place; a read mid-write is
		// retried at the next poll.
		return 0, false, nil
	}
	return n, complete, nil
}

// read reads what is new in the current segment, moving to the next one
// when it is complete. It reports whether it read anything.
func (src *CommitLogSource) read(ctx context.Context) (bool, error) {
	if src.file == nil || src.done {
		ids, err := src.segments()
		if err != nil {
			return false, err
		}
		next := int64(0)
		for _, id := range ids {
			if id > src.seg || id == src.seg && !src.done {
				next = id
				break
			}
		}
		if next == 0 {
			return false, nil
		}
		if err := src.open(next); err != nil {
			return false, err
		}
	}
	synced, complete, err := src.index(src.seg)
	if errors.Is(err, os.ErrNotExist) {
		// Removed under the source, by another consumer or by hand.
		src.closeFile()
		src.done = true
		return true, nil
	}
	if err != nil {
		return false, err
	}
	// An uncompressed segment is preallocated: what is synced is read. A
	// compressed one is written a section at a time, and its index counts
	// uncompressed bytes, not the file's: what is written so far is read,
	// and readSections takes the sections that are synced.
	want := synced
	if src.header.compressor != "" {
		info, err := src.file.Stat()
		if err != nil {
			return false, err
		}
		want = int(info.Size())
	}
	if want > len(src.buf) {
		n := len(src.buf)
		src.buf = slices.Grow(src.buf, want-n)[:want]
		m, err := src.file.ReadAt(src.buf[n:], int64(n))
		// Only the bytes read are kept: a byte not yet there is read again
		// at the next poll, never taken as a zero.
		src.buf = src.buf[:n+m]
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
	}
	if src.header.size == 0 {
		if len(src.buf) < 18 {
			return false, nil
		}
		if src.header, err = readSegmentHeader(src.buf); err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return false, nil
			}
			return false, fmt.Errorf("cassandra: segment %d: %w", src.seg, err)
		}
	}
	before := src.from
	src.from, src.ufrom, err = readSections(src.header, src.buf, src.from, src.ufrom, synced, func(section int, muts []segmentMutation) error {
		return src.section(ctx, section, muts)
	})
	if err != nil {
		return false, fmt.Errorf("cassandra: segment %d: %w", src.seg, err)
	}
	if complete && src.from == before {
		src.closeFile()
		src.done = true
		return true, nil
	}
	return src.from != before, nil
}

func (src *CommitLogSource) open(id int64) error {
	src.closeFile()
	matches, _ := filepath.Glob(filepath.Join(src.opts.Dir, fmt.Sprintf("CommitLog-*-%d.log", id)))
	if len(matches) == 0 {
		return fmt.Errorf("cassandra: segment %d has an index but no log", id)
	}
	f, err := os.Open(matches[0])
	if err != nil {
		return err
	}
	if id != src.seg {
		src.skipSection, src.skipEnd = 0, 0
	}
	src.seg, src.file, src.header, src.buf, src.from, src.ufrom, src.done = id, f, segmentHeader{}, src.buf[:0], 0, 0, false
	return nil
}

func (src *CommitLogSource) closeFile() {
	if src.file != nil {
		src.file.Close()
		src.file = nil
	}
	src.buf = src.buf[:0]
}

// section turns a section's mutations into changes.
func (src *CommitLogSource) section(ctx context.Context, section int, muts []segmentMutation) (err error) {
	// A section that fails is read again, whole, by the next call.
	defer func(n int) {
		if err != nil {
			src.pending = src.pending[:n]
		}
	}(len(src.pending))
	for _, m := range muts {
		if section < src.skipSection || section == src.skipSection && m.end <= src.skipEnd {
			continue
		}
		updates, err := src.decode(ctx, m.data)
		if err != nil {
			return err
		}
		pos := commitLogPosition(src.seg, section, m.end)
		first := len(src.pending)
		for i := range updates {
			if src.match(updates[i].table) {
				if err := src.changes(&updates[i], string(pos)); err != nil {
					return err
				}
			}
		}
		if n := len(src.pending); n > first {
			src.pending[n-1].Position = pos
		}
	}
	return nil
}

// decode decodes a mutation, reading the schema again once when it names a
// table or a column the source does not know. A table that is still unknown
// was dropped: its writes are skipped.
func (src *CommitLogSource) decode(ctx context.Context, b []byte) ([]clUpdate, error) {
	for attempt := 0; ; attempt++ {
		updates, unknown, err := decodeMutation(b, src.schema)
		if err == nil && unknown == nil {
			return updates, nil
		}
		if attempt > 0 {
			if unknown != nil {
				return nil, nil
			}
			return nil, err
		}
		schema, lerr := src.s.loadSchema(ctx)
		if lerr != nil {
			return nil, lerr
		}
		src.schema = schema
	}
}

// changes appends the changes of a partition's update to pending.
func (src *CommitLogSource) changes(u *clUpdate, txID string) error {
	t := u.table
	base := cdc.Change{
		Table:     cdc.Table{Database: t.keyspace, Table: t.name},
		TxID:      txID,
		Committed: time.UnixMicro(u.maxWritten).UTC(),
	}
	parts, err := splitKey(t, u.key)
	if err != nil {
		return err
	}
	pkey := make(map[string]any, len(t.partition)+len(t.clustering))
	for i, c := range t.partition {
		if pkey[c.name], err = decode(&c.typ, parts[i]); err != nil {
			return err
		}
	}
	keyWith := func(clustering [][]byte) (map[string]any, error) {
		k := make(map[string]any, len(pkey)+len(clustering))
		for name, v := range pkey {
			k[name] = v
		}
		for i, v := range clustering {
			if v == nil {
				continue
			}
			c := t.clustering[i]
			var err error
			if k[c.name], err = decode(&c.typ, v); err != nil {
				return nil, err
			}
		}
		return k, nil
	}

	if u.deletion != 0 {
		c := base
		c.Op = cdc.Delete
		c.Key, _ = keyWith(nil)
		src.pending = append(src.pending, c)
	}
	var start *clMarker
	for i := range u.markers {
		m := &u.markers[i]
		switch m.kind {
		case boundInclStart, boundExclStart:
			start = m
			continue
		case boundExclEnd, boundInclEnd, boundExclEndInclStart, boundInclEndExclStart:
			c := base
			c.Op = cdc.Delete
			c.Key, _ = keyWith(nil)
			if c.Statement, err = src.bounds(t, start, m); err != nil {
				return err
			}
			src.pending = append(src.pending, c)
			start = nil
			if m.kind == boundExclEndInclStart || m.kind == boundInclEndExclStart {
				start = m
			}
		}
	}
	if u.static != nil && len(u.static.cells) > 0 {
		c := base
		c.Op = cdc.Update
		c.Key, _ = keyWith(nil)
		if c.After, c.Removed, err = values(u.static); err != nil {
			return err
		}
		src.pending = append(src.pending, c)
	}
	for i := range u.rows {
		row := &u.rows[i]
		c := base
		if c.Key, err = keyWith(row.clustering); err != nil {
			return err
		}
		switch {
		case row.deletion != 0 && len(row.cells) == 0:
			c.Op = cdc.Delete
		case row.liveness != 0:
			c.Op = cdc.Insert
		default:
			c.Op = cdc.Update
		}
		if c.Op != cdc.Delete {
			if c.After, c.Removed, err = values(row); err != nil {
				return err
			}
		}
		src.pending = append(src.pending, c)
	}
	return nil
}

// values gives a row's written columns, and the ones it set to null.
func values(row *clRow) (map[string]any, []string, error) {
	after := map[string]any{}
	var removed []string
	cleared := func(c *clColumn) bool { return slices.Contains(row.cleared, c) }
	for i := 0; i < len(row.cells); {
		c := row.cells[i].col
		j := i
		for j < len(row.cells) && row.cells[j].col == c {
			j++
		}
		cells := row.cells[i:j]
		i = j
		if c.dropped {
			continue
		}
		if !c.complex {
			cell := cells[0]
			if cell.tombstone {
				removed = append(removed, c.name)
				continue
			}
			v, err := decode(&c.typ, cell.value)
			if err != nil {
				return nil, nil, err
			}
			after[c.name] = v
			continue
		}
		v, n, err := collection(c, cells)
		if err != nil {
			return nil, nil, err
		}
		if n > 0 {
			after[c.name] = v
		} else if cleared(c) {
			removed = append(removed, c.name)
		}
	}
	// A collection deleted as a whole has no cells.
	for _, c := range row.cleared {
		if c.dropped || slices.Contains(removed, c.name) {
			continue
		}
		if _, ok := after[c.name]; !ok {
			removed = append(removed, c.name)
		}
	}
	return after, removed, nil
}

// collection builds a collection's or a user-defined type's value from its
// live cells, and says how many there were.
func collection(c *clColumn, cells []clCell) (any, int, error) {
	t := &c.typ
	n := 0
	switch t.ID {
	case TypeList, TypeSet:
		out := []any{}
		for _, cell := range cells {
			if cell.tombstone {
				continue
			}
			b := cell.value
			if t.ID == TypeSet {
				b = cell.path
			}
			v, err := decode(t.Elem, b)
			if err != nil {
				return nil, 0, err
			}
			out = append(out, v)
			n++
		}
		return out, n, nil
	case TypeMap:
		out := map[any]any{}
		for _, cell := range cells {
			if cell.tombstone {
				continue
			}
			k, err := decode(t.Key, cell.path)
			if err != nil {
				return nil, 0, err
			}
			v, err := decode(t.Elem, cell.value)
			if err != nil {
				return nil, 0, err
			}
			out[mapKey(k)] = v
			n++
		}
		return out, n, nil
	case TypeUDT:
		out := map[string]any{}
		for _, cell := range cells {
			if len(cell.path) != 2 {
				return nil, 0, fmt.Errorf("cassandra: malformed field of %s", c.name)
			}
			i := int(binary.BigEndian.Uint16(cell.path))
			if i >= len(t.Fields) {
				continue
			}
			n++
			if cell.tombstone {
				out[t.Fields[i].Name] = nil
				continue
			}
			v, err := decode(&t.Fields[i].Type, cell.value)
			if err != nil {
				return nil, 0, err
			}
			out[t.Fields[i].Name] = v
		}
		return out, n, nil
	}
	return nil, 0, fmt.Errorf("cassandra: column %s is not a collection", c.name)
}

// bounds describes a range deletion's clustering bounds, as CQL.
func (src *CommitLogSource) bounds(t *clTable, start, end *clMarker) (string, error) {
	var parts []string
	bound := func(m *clMarker, op string) error {
		if m == nil || len(m.values) == 0 {
			return nil
		}
		cols := make([]string, len(m.values))
		vals := make([]string, len(m.values))
		for i, b := range m.values {
			v, err := decode(&t.clustering[i].typ, b)
			if err != nil {
				return err
			}
			cols[i] = quoteIdent(t.clustering[i].name)
			vals[i] = cqlLiteral(v)
		}
		if len(cols) == 1 {
			parts = append(parts, cols[0]+" "+op+" "+vals[0])
		} else {
			parts = append(parts, "("+strings.Join(cols, ", ")+") "+op+" ("+strings.Join(vals, ", ")+")")
		}
		return nil
	}
	if start != nil {
		op := ">="
		if start.kind == boundExclStart || start.kind == boundInclEndExclStart {
			op = ">"
		}
		if err := bound(start, op); err != nil {
			return "", err
		}
	}
	op := "<="
	if end.kind == boundExclEnd || end.kind == boundExclEndInclStart {
		op = "<"
	}
	if err := bound(end, op); err != nil {
		return "", err
	}
	return strings.Join(parts, " AND "), nil
}

// cqlLiteral writes a clustering value as a CQL literal.
func cqlLiteral(v any) string {
	switch x := v.(type) {
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	case []byte:
		return fmt.Sprintf("0x%x", x)
	case time.Time:
		return "'" + x.Format("2006-01-02T15:04:05.000Z07:00") + "'"
	case nil:
		return "null"
	}
	return fmt.Sprint(v)
}

// Ack records that every change up to pos is processed. With Delete, the
// segments before pos's are removed from Dir.
func (src *CommitLogSource) Ack(_ context.Context, pos cdc.Position) error {
	seg, _, _, err := parseCommitLogPosition(pos)
	if err != nil {
		return err
	}
	if !src.opts.Delete {
		return nil
	}
	ids, err := src.segments()
	if err != nil {
		return err
	}
	for _, id := range ids {
		if id >= seg {
			break
		}
		if _, complete, err := src.index(id); err != nil || !complete {
			continue
		}
		for _, suffix := range []string{".log", "_cdc.idx"} {
			matches, _ := filepath.Glob(filepath.Join(src.opts.Dir, fmt.Sprintf("CommitLog-*-%d%s", id, suffix)))
			for _, m := range matches {
				if err := os.Remove(m); err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
		}
	}
	return nil
}

// Close stops the source; the session stays open.
func (src *CommitLogSource) Close(context.Context) error {
	src.closed = true
	src.closeFile()
	return nil
}

var (
	_ cdc.Source = (*CommitLogSource)(nil)
	_ cdc.Acker  = (*CommitLogSource)(nil)
)
