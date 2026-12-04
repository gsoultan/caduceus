// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// ScyllaCDCOptions configures Session.NewScyllaCDCSource.
type ScyllaCDCOptions struct {
	// Tables are the tables to read, as keyspace.table; each must have CDC
	// on: WITH cdc = {'enabled': true}, with 'preimage' and 'postimage' for
	// Before and a whole After.
	Tables []string
	// Resume is a Position a source gave: reading starts after it.
	Resume cdc.Position
	// FromStart, without Resume, reads every change the logs still hold
	// (their TTL is a day by default). Otherwise reading starts now.
	FromStart bool
	// ConfidenceWindow is how far behind the present reading stays, so that
	// a write whose timestamp is a little in the past still lands before
	// its window is read; 0 means 30 seconds.
	ConfidenceWindow time.Duration
	// WindowSize bounds the time one read covers; 0 means a minute.
	WindowSize time.Duration
	// PollInterval is how long Next sleeps when it has caught up; 0 means
	// one second.
	PollInterval time.Duration
	// Consistency of the reads of the logs; 0 means the session's.
	Consistency Consistency
}

// ScyllaCDCSource reads ScyllaDB's CDC log tables as a cdc.Source.
//
// ScyllaDB writes each change to a table into its CDC log, partitioned by
// streams that change with each CDC generation as the cluster's topology
// changes. The source follows the generations in
// system_distributed.cdc_generation_timestamps and
// cdc_streams_descriptions_v2, reads every stream of each table in windows
// of time that stay ConfidenceWindow behind the present, and merges them in
// time order.
//
// Each CQL write is a change: an insert is Insert, an update Update, a
// row's or a partition's deletion Delete, and a range deletion Delete with
// its bounds in Statement. Before is the pre-image and After the post-image
// when the table has them; without a post-image After holds what the write
// set, and Removed the columns it set to null, and for a collection it set
// only the elements added. Key is the primary key, or the partition key for
// a partition's deletion. TxID is the write's cdc$time. Position is set on
// the last change of each cdc$time and is that timeuuid: resuming reads what
// came after it.
//
// The source uses the session it was made from, which stays the caller's;
// Close stops the source only.
type ScyllaCDCSource struct {
	s       *Session
	opts    ScyllaCDCOptions
	tables  []*cdcTable
	after   UUID // exclusive lower bound of the next window
	pending []cdc.Change
	closed  bool
}

type cdcTable struct {
	keyspace, name string
	partition      []string
	clustering     []string
}

// NewScyllaCDCSource reads the CDC logs of opts.Tables.
func (s *Session) NewScyllaCDCSource(ctx context.Context, opts ScyllaCDCOptions) (*ScyllaCDCSource, error) {
	if len(opts.Tables) == 0 {
		return nil, fmt.Errorf("cassandra: no tables to read CDC from")
	}
	if opts.ConfidenceWindow <= 0 {
		opts.ConfidenceWindow = 30 * time.Second
	}
	if opts.WindowSize <= 0 {
		opts.WindowSize = time.Minute
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = time.Second
	}
	src := &ScyllaCDCSource{s: s, opts: opts}
	for _, name := range opts.Tables {
		ks, table, ok := strings.Cut(name, ".")
		if !ok {
			return nil, fmt.Errorf("cassandra: CDC table %q is not keyspace.table", name)
		}
		t := &cdcTable{keyspace: ks, name: table}
		it := s.Query(ctx, "SELECT column_name, kind, position FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?", ks, table)
		type col struct {
			name string
			pos  int
		}
		var pk, ck []col
		for it.Next() {
			var c col
			var kind string
			if err := it.Scan(&c.name, &kind, &c.pos); err != nil {
				it.Close()
				return nil, err
			}
			switch kind {
			case "partition_key":
				pk = append(pk, c)
			case "clustering":
				ck = append(ck, c)
			}
		}
		if err := it.Close(); err != nil {
			return nil, err
		}
		if len(pk) == 0 {
			return nil, fmt.Errorf("cassandra: no table %s", name)
		}
		byPos := func(a, b col) int { return a.pos - b.pos }
		slices.SortFunc(pk, byPos)
		slices.SortFunc(ck, byPos)
		for _, c := range pk {
			t.partition = append(t.partition, c.name)
		}
		for _, c := range ck {
			t.clustering = append(t.clustering, c.name)
		}
		src.tables = append(src.tables, t)
	}
	switch {
	case opts.Resume != "":
		u, err := ParseUUID(string(opts.Resume))
		if err != nil || u.Version() != 1 {
			return nil, fmt.Errorf("cassandra: invalid CDC position %q", opts.Resume)
		}
		src.after = u
	case opts.FromStart:
		src.after = MaxTimeUUID(time.Unix(0, 0))
	default:
		src.after = MaxTimeUUID(time.Now().Add(-100 * time.Nanosecond))
	}
	return src, nil
}

// Next returns the next change, waiting for one until ctx ends.
func (src *ScyllaCDCSource) Next(ctx context.Context) (cdc.Change, error) {
	for {
		if src.closed {
			return cdc.Change{}, cdc.ErrClosed
		}
		if len(src.pending) > 0 {
			ch := src.pending[0]
			src.pending = src.pending[1:]
			return ch, nil
		}
		advanced, err := src.window(ctx)
		if err != nil {
			return cdc.Change{}, err
		}
		if advanced {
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

// Close stops the source; the session stays open.
func (src *ScyllaCDCSource) Close(context.Context) error {
	src.closed = true
	return nil
}

// generation is a CDC generation's start and its streams.
type generation struct {
	start, end time.Time // end is zero for the current one
}

// generations reads the generations' start times, oldest first.
func (src *ScyllaCDCSource) generations(ctx context.Context) ([]generation, error) {
	// The generation tables are written to every node before they are used,
	// and system_distributed's replication outnumbers a small cluster.
	it := src.s.Query(ctx, "SELECT time, expired FROM system_distributed.cdc_generation_timestamps WHERE key = 'timestamps'", WithConsistency(One))
	var starts []time.Time
	for it.Next() {
		var start time.Time
		var expired *time.Time
		if err := it.Scan(&start, &expired); err != nil {
			it.Close()
			return nil, err
		}
		starts = append(starts, start)
	}
	if err := it.Close(); err != nil {
		return nil, err
	}
	slices.SortFunc(starts, func(a, b time.Time) int { return a.Compare(b) })
	gens := make([]generation, len(starts))
	for i, t := range starts {
		gens[i].start = t
		if i+1 < len(starts) {
			gens[i].end = starts[i+1]
		}
	}
	return gens, nil
}

func (src *ScyllaCDCSource) consistency() QueryOption {
	if src.opts.Consistency != 0 {
		return WithConsistency(src.opts.Consistency)
	}
	return WithConsistency(src.s.config.Consistency)
}

// window reads the next window of time; it reports whether it moved on.
func (src *ScyllaCDCSource) window(ctx context.Context) (bool, error) {
	gens, err := src.generations(ctx)
	if err != nil {
		return false, err
	}
	if len(gens) == 0 {
		return false, nil
	}
	from := src.after.Time()
	// The generation whose time holds the window's start.
	g := gens[0]
	for _, x := range gens {
		if !x.start.After(from) {
			g = x
		}
	}
	if from.Before(g.start) {
		from = g.start
	}
	to := time.Now().Add(-src.opts.ConfidenceWindow)
	if limit := from.Add(src.opts.WindowSize); to.After(limit) {
		to = limit
	}
	if !g.end.IsZero() && to.After(g.end) {
		to = g.end
	}
	if !to.After(from) {
		return false, nil
	}
	streams, err := src.streams(ctx, g.start)
	if err != nil {
		return false, err
	}
	upper := MinTimeUUID(to)
	var rows []cdcRow
	for _, t := range src.tables {
		for chunk := range slices.Chunk(streams, 100) {
			got, err := src.read(ctx, t, chunk, upper)
			if err != nil {
				return false, err
			}
			rows = append(rows, got...)
		}
	}
	slices.SortStableFunc(rows, func(a, b cdcRow) int {
		if c := compareTimeUUID(a.time, b.time); c != 0 {
			return c
		}
		if c := bytes.Compare(a.stream, b.stream); c != 0 {
			return c
		}
		return int(a.seq) - int(b.seq)
	})
	src.pending = append(src.pending, assemble(rows)...)
	src.after = MaxTimeUUID(to.Add(-100 * time.Nanosecond))
	return true, nil
}

// streams are a generation's stream ids.
func (src *ScyllaCDCSource) streams(ctx context.Context, start time.Time) ([][]byte, error) {
	it := src.s.Query(ctx, "SELECT streams FROM system_distributed.cdc_streams_descriptions_v2 WHERE time = ?", start, WithConsistency(One))
	var out [][]byte
	for it.Next() {
		var set [][]byte
		if err := it.Scan(&set); err != nil {
			it.Close()
			return nil, err
		}
		out = append(out, set...)
	}
	return out, it.Close()
}

// cdcRow is one row of a CDC log.
type cdcRow struct {
	table   *cdcTable
	stream  []byte
	time    UUID
	seq     int32
	op      int8
	values  map[string]any
	deleted []string // columns the write set to null
	removed map[string]any
}

func (src *ScyllaCDCSource) read(ctx context.Context, t *cdcTable, streams [][]byte, upper UUID) ([]cdcRow, error) {
	cql := fmt.Sprintf(`SELECT * FROM %s.%s WHERE "cdc$stream_id" IN ? AND "cdc$time" > ? AND "cdc$time" < ?`,
		quoteIdent(t.keyspace), quoteIdent(t.name+"_scylla_cdc_log"))
	it := src.s.Query(ctx, cql, streams, src.after, upper, src.consistency())
	var out []cdcRow
	for it.Next() {
		m, err := it.MapScan()
		if err != nil {
			it.Close()
			return nil, err
		}
		r := cdcRow{table: t, values: map[string]any{}, removed: map[string]any{}}
		r.stream, _ = m["cdc$stream_id"].([]byte)
		r.time, _ = m["cdc$time"].(UUID)
		r.seq, _ = m["cdc$batch_seq_no"].(int32)
		r.op, _ = m["cdc$operation"].(int8)
		for k, v := range m {
			switch {
			case strings.HasPrefix(k, "cdc$deleted_elements_"):
				if v != nil {
					r.removed[strings.TrimPrefix(k, "cdc$deleted_elements_")] = v
				}
			case strings.HasPrefix(k, "cdc$deleted_"):
				if v == true {
					r.deleted = append(r.deleted, strings.TrimPrefix(k, "cdc$deleted_"))
				}
			case strings.HasPrefix(k, "cdc$"):
			default:
				r.values[k] = v
			}
		}
		slices.Sort(r.deleted)
		out = append(out, r)
	}
	return out, it.Close()
}

// CDC log operations.
const (
	cdcPreImage        = 0
	cdcUpdate          = 1
	cdcInsert          = 2
	cdcRowDelete       = 3
	cdcPartitionDelete = 4
	cdcRangeStartIncl  = 5
	cdcRangeStartExcl  = 6
	cdcRangeEndIncl    = 7
	cdcRangeEndExcl    = 8
	cdcPostImage       = 9
)

// assemble turns sorted log rows into changes: a pre-image goes with the
// operation after it, a post-image with the one before it.
func assemble(rows []cdcRow) []cdc.Change {
	var out []cdc.Change
	var pre map[string]any
	var rangeStart *cdcRow
	for i := range rows {
		r := &rows[i]
		t := r.table
		base := cdc.Change{Table: cdc.Table{Database: t.keyspace, Table: t.name}, TxID: r.time.String(), Committed: r.time.Time()}
		switch r.op {
		case cdcPreImage:
			pre = nonNull(r.values)
			continue
		case cdcPostImage:
			if n := len(out); n > 0 && out[n-1].TxID == base.TxID {
				out[n-1].After = nonNull(r.values)
				out[n-1].Removed = nil
			}
			continue
		case cdcInsert, cdcUpdate:
			base.Op = cdc.Update
			if r.op == cdcInsert {
				base.Op = cdc.Insert
			}
			after := nonNull(r.values)
			for _, c := range r.deleted {
				if _, set := after[c]; !set {
					base.Removed = append(base.Removed, c)
				}
			}
			base.After = after
			base.Key = pick(r.values, t.partition, t.clustering)
		case cdcRowDelete:
			base.Op = cdc.Delete
			base.Key = pick(r.values, t.partition, t.clustering)
		case cdcPartitionDelete:
			base.Op = cdc.Delete
			base.Key = pick(r.values, t.partition, nil)
		case cdcRangeStartIncl, cdcRangeStartExcl:
			rangeStart = r
			continue
		case cdcRangeEndIncl, cdcRangeEndExcl:
			base.Op = cdc.Delete
			base.Key = pick(r.values, t.partition, nil)
			base.Statement = rangeBounds(t, rangeStart, r)
			rangeStart = nil
		default:
			continue
		}
		if pre != nil {
			base.Before, pre = pre, nil
		}
		out = append(out, base)
	}
	for i := range out {
		if i == len(out)-1 || out[i+1].TxID != out[i].TxID {
			out[i].Position = cdc.Position(out[i].TxID)
		}
	}
	return out
}

// rangeBounds describes a range deletion's clustering bounds, as CQL.
func rangeBounds(t *cdcTable, start, end *cdcRow) string {
	var parts []string
	bound := func(r *cdcRow, op string) {
		if r == nil {
			return
		}
		var cols []string
		var vals []string
		for _, c := range t.clustering {
			v, ok := r.values[c]
			if !ok || v == nil {
				break
			}
			cols = append(cols, quoteIdent(c))
			vals = append(vals, fmt.Sprint(v))
		}
		if len(cols) == 0 {
			return
		}
		if len(cols) == 1 {
			parts = append(parts, cols[0]+" "+op+" "+vals[0])
			return
		}
		parts = append(parts, "("+strings.Join(cols, ", ")+") "+op+" ("+strings.Join(vals, ", ")+")")
	}
	if start != nil {
		op := ">="
		if start.op == cdcRangeStartExcl {
			op = ">"
		}
		bound(start, op)
	}
	op := "<="
	if end.op == cdcRangeEndExcl {
		op = "<"
	}
	bound(end, op)
	return strings.Join(parts, " AND ")
}

func nonNull(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		if v != nil {
			out[k] = v
		}
	}
	return out
}

func pick(m map[string]any, a, b []string) map[string]any {
	out := make(map[string]any, len(a)+len(b))
	for _, c := range a {
		out[c] = m[c]
	}
	for _, c := range b {
		out[c] = m[c]
	}
	return out
}

// compareTimeUUID orders timeuuids as Cassandra does: by time, then by
// their bytes.
func compareTimeUUID(a, b UUID) int {
	if c := a.Time().Compare(b.Time()); c != 0 {
		return c
	}
	return bytes.Compare(a[8:], b[8:])
}

var _ cdc.Source = (*ScyllaCDCSource)(nil)
