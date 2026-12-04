// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// CDCOptions configures NewCDCSource.
type CDCOptions struct {
	// CaptureInstances names the capture instances to read; empty reads
	// every one in the database, and picks up instances created later.
	CaptureInstances []string
	// Resume is a Position a Source gave: reading starts after it.
	Resume cdc.Position
	// FromStart, without Resume, reads every change the change tables still
	// hold. Otherwise reading starts with changes committed after
	// NewCDCSource returns.
	FromStart bool
	// PollInterval is how long Next waits between polls that found nothing;
	// 0 means one second.
	PollInterval time.Duration
}

// CDCSource reads SQL Server change data capture as a cdc.Source.
//
// SQL Server's capture job copies committed changes from the log into change
// tables; CDCSource polls them with cdc.fn_cdc_get_all_changes_<instance>,
// up to sys.fn_cdc_get_max_lsn, merging every instance in commit order. CDC
// must be on for the database (sys.sp_cdc_enable_db) and each table
// (sys.sp_cdc_enable_table), and SQL Server Agent must be running the capture
// job; Azure SQL Database runs its own scheduler.
//
// A change's TxID and Position are its transaction's commit LSN in hex; the
// Position is set on the last change of each transaction and is where a new
// CDCSource resumes. An update carries Before and After. A DDL change, from
// cdc.ddl_history, carries the statement. The change tables keep what their
// cleanup job allows, three days by default; a Position older than that
// resumes at the oldest change still held.
//
// A CDCSource owns its connection and is not safe for concurrent use.
type CDCSource struct {
	conn    *Conn
	opts    CDCOptions
	fixed   bool
	tables  map[string]*captureInstance
	from    []byte // the lowest LSN not yet read
	pending []cdc.Change
	closed  bool
}

type captureInstance struct {
	name     string
	objectID int32 // the change table's
	table    cdc.Table
	key      []string
}

// NewCDCSource reads change data capture over conn, which it owns from then
// on: Close closes it.
func NewCDCSource(ctx context.Context, conn *Conn, opts CDCOptions) (*CDCSource, error) {
	s := &CDCSource{conn: conn, opts: opts, fixed: len(opts.CaptureInstances) > 0}
	if err := s.discover(ctx); err != nil {
		return nil, err
	}
	switch {
	case opts.Resume != "":
		lsn, err := hex.DecodeString(string(opts.Resume))
		if err != nil || len(lsn) != 10 {
			return nil, fmt.Errorf("mssql: invalid CDC position %q", opts.Resume)
		}
		if err := conn.QueryRow(ctx, "SELECT sys.fn_cdc_increment_lsn(@p1)", lsn).Scan(&s.from); err != nil {
			return nil, err
		}
	case opts.FromStart:
		s.from = make([]byte, 10)
	default:
		var max []byte
		if err := conn.QueryRow(ctx, "SELECT sys.fn_cdc_get_max_lsn()").Scan(&max); err != nil {
			return nil, err
		}
		if max == nil {
			s.from = make([]byte, 10)
		} else if err := conn.QueryRow(ctx, "SELECT sys.fn_cdc_increment_lsn(@p1)", max).Scan(&s.from); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// discover reads the capture instances and their key columns.
func (s *CDCSource) discover(ctx context.Context) error {
	rows, err := s.conn.Query(ctx, `SELECT ct.capture_instance, ct.object_id, sc.name, t.name
FROM cdc.change_tables ct
JOIN sys.tables t ON t.object_id = ct.source_object_id
JOIN sys.schemas sc ON sc.schema_id = t.schema_id`)
	if err != nil {
		return err
	}
	found := map[string]*captureInstance{}
	for rows.Next() {
		ci := &captureInstance{table: cdc.Table{Database: s.conn.Database()}}
		if err := rows.Scan(&ci.name, &ci.objectID, &ci.table.Schema, &ci.table.Table); err != nil {
			rows.Close()
			return err
		}
		found[ci.name] = ci
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	tables := map[string]*captureInstance{}
	if s.fixed {
		for _, name := range s.opts.CaptureInstances {
			ci, ok := found[name]
			if !ok {
				return fmt.Errorf("mssql: no CDC capture instance %q", name)
			}
			tables[name] = ci
		}
	} else {
		tables = found
	}
	for name, ci := range tables {
		if old, ok := s.tables[name]; ok && old.objectID == ci.objectID {
			tables[name] = old
			continue
		}
		rows, err := s.conn.Query(ctx, "SELECT column_name FROM cdc.index_columns WHERE object_id = @p1 ORDER BY index_ordinal", ci.objectID)
		if err != nil {
			return err
		}
		for rows.Next() {
			var col string
			if err := rows.Scan(&col); err != nil {
				rows.Close()
				return err
			}
			ci.key = append(ci.key, col)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	s.tables = tables
	return nil
}

// Next returns the next change, polling until there is one or ctx ends.
func (s *CDCSource) Next(ctx context.Context) (cdc.Change, error) {
	for {
		if s.closed {
			return cdc.Change{}, cdc.ErrClosed
		}
		if len(s.pending) > 0 {
			ch := s.pending[0]
			s.pending = s.pending[1:]
			return ch, nil
		}
		found, err := s.poll(ctx)
		if err != nil {
			return cdc.Change{}, err
		}
		if found {
			continue
		}
		interval := s.opts.PollInterval
		if interval <= 0 {
			interval = time.Second
		}
		t := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			t.Stop()
			return cdc.Change{}, ctx.Err()
		case <-t.C:
		}
	}
}

// row is one row of a change function's result, or one DDL statement.
type cdcRow struct {
	lsn, seq  []byte
	op        int32
	ci        *captureInstance
	committed time.Time
	values    map[string]any
	ddl       string
}

// poll reads every change up to the current maximum LSN.
func (s *CDCSource) poll(ctx context.Context) (bool, error) {
	if !s.fixed {
		if err := s.discover(ctx); err != nil {
			return false, err
		}
	}
	var to []byte
	if err := s.conn.QueryRow(ctx, "SELECT sys.fn_cdc_get_max_lsn()").Scan(&to); err != nil {
		return false, err
	}
	if to == nil || bytes.Compare(s.from, to) > 0 {
		return false, nil
	}
	var all []cdcRow
	names := make([]string, 0, len(s.tables))
	for name := range s.tables {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		rows, err := s.read(ctx, s.tables[name], to)
		if err != nil {
			return false, err
		}
		all = append(all, rows...)
	}
	sort.SliceStable(all, func(i, j int) bool {
		if c := bytes.Compare(all[i].lsn, all[j].lsn); c != 0 {
			return c < 0
		}
		// DDL, which has no seqval, goes first.
		if c := bytes.Compare(all[i].seq, all[j].seq); c != 0 {
			return c < 0
		}
		return all[i].op < all[j].op
	})
	before := map[string]map[string]any{}
	for i, r := range all {
		ch := cdc.Change{Table: r.ci.table, TxID: hex.EncodeToString(r.lsn), Committed: r.committed}
		switch r.op {
		case 0:
			ch.Op, ch.Statement = cdc.DDL, r.ddl
		case 1:
			ch.Op, ch.Before = cdc.Delete, r.values
		case 2:
			ch.Op, ch.After = cdc.Insert, r.values
		case 3:
			before[r.ci.name+"\x00"+string(r.seq)] = r.values
			continue
		case 4:
			k := r.ci.name + "\x00" + string(r.seq)
			ch.Op, ch.Before, ch.After = cdc.Update, before[k], r.values
			delete(before, k)
		default:
			continue
		}
		if ch.Op != cdc.DDL {
			ch.Key = keyOf(r.ci.key, ch.Before, ch.After)
		}
		if i == len(all)-1 || !bytes.Equal(all[i+1].lsn, r.lsn) {
			ch.Position = cdc.Position(hex.EncodeToString(r.lsn))
		}
		s.pending = append(s.pending, ch)
	}
	var next []byte
	if err := s.conn.QueryRow(ctx, "SELECT sys.fn_cdc_increment_lsn(@p1)", to).Scan(&next); err != nil {
		return false, err
	}
	s.from = next
	return len(s.pending) > 0, nil
}

// read returns one capture instance's changes and DDL from s.from to to.
func (s *CDCSource) read(ctx context.Context, ci *captureInstance, to []byte) ([]cdcRow, error) {
	// The function refuses a lower bound under the instance's minimum, which
	// rises as cleanup runs and starts where a new instance began.
	query := `DECLARE @from binary(10) = @p1, @min binary(10) = sys.fn_cdc_get_min_lsn(@p3);
IF @from < @min SET @from = @min;
IF @from <= @p2
SELECT sys.fn_cdc_map_lsn_to_time(__$start_lsn) AS [__$committed], * FROM cdc.` + quoteName("fn_cdc_get_all_changes_"+ci.name) + `(@from, @p2, N'all update old')`
	rows, err := s.conn.Query(ctx, query, s.from, to, ci.name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []cdcRow
	cols := rows.Columns()
	for rows.Next() {
		if cols == nil {
			cols = rows.Columns()
		}
		values, err := rows.Values()
		if err != nil {
			return nil, err
		}
		r := cdcRow{ci: ci, values: map[string]any{}}
		for i, col := range cols {
			switch col.Name {
			case "__$committed":
				r.committed, _ = values[i].(time.Time)
			case "__$start_lsn":
				r.lsn, _ = values[i].([]byte)
			case "__$seqval":
				r.seq, _ = values[i].([]byte)
			case "__$operation":
				r.op = int32Of(values[i])
			default:
				if !strings.HasPrefix(col.Name, "__$") {
					r.values[col.Name] = values[i]
				}
			}
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	ddl, err := s.conn.Query(ctx, `SELECT ddl_lsn, ddl_time, ddl_command FROM cdc.ddl_history
WHERE object_id = @p1 AND ddl_lsn >= @p2 AND ddl_lsn <= @p3`, ci.objectID, s.from, to)
	if err != nil {
		return nil, err
	}
	defer ddl.Close()
	for ddl.Next() {
		r := cdcRow{ci: ci}
		if err := ddl.Scan(&r.lsn, &r.committed, &r.ddl); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, ddl.Err()
}

func int32Of(v any) int32 {
	switch n := v.(type) {
	case int32:
		return n
	case int64:
		return int32(n)
	case int16:
		return int32(n)
	case uint8:
		return int32(n)
	}
	return -1
}

func keyOf(columns []string, before, after map[string]any) map[string]any {
	if len(columns) == 0 {
		return nil
	}
	from := after
	if before != nil {
		from = before
	}
	key := make(map[string]any, len(columns))
	for _, c := range columns {
		key[c] = from[c]
	}
	return key
}

// quoteName brackets an identifier as QUOTENAME does.
func quoteName(s string) string {
	return "[" + strings.ReplaceAll(s, "]", "]]") + "]"
}

// Close closes the connection; Next then returns cdc.ErrClosed.
func (s *CDCSource) Close(ctx context.Context) error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.conn.Close(ctx)
}

var _ cdc.Source = (*CDCSource)(nil)
