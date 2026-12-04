// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/cdc"
	"github.com/gsoultan/caduceus/mysql/binlog"
)

// CDCOptions choose where a CDC source starts and what it reports.
type CDCOptions struct {
	// ServerID is the replica id the stream runs as; see BinlogDumpOptions.
	ServerID uint32

	// Resume is a Position a source gave before, and the stream resumes
	// after it: a binary log file and offset, "binlog.000042:1234", or a
	// GTID set, MySQL's "uuid:1-77" or MariaDB's "0-1-77". Empty starts at
	// the end of the log, after every transaction committed so far.
	Resume cdc.Position

	// GTID, when Resume is empty, starts from the server's GTID set rather
	// than its file and offset, so that every Position is a GTID set: one
	// that still holds after a failover to another server. It needs
	// gtid_mode ON on MySQL; MariaDB always has GTIDs.
	GTID bool

	// Include, if set, reports whether to report changes to a table. DDL is
	// asked with Table empty.
	Include func(cdc.Table) bool

	// HeartbeatPeriod is as in BinlogDumpOptions.
	HeartbeatPeriod time.Duration
}

// ConnectCDC follows the server's binary log as a cdc.Source: every row
// inserted, updated or deleted, as a change with its values by column name,
// every TRUNCATE, and every other statement outside a transaction, DDL above
// all, as a DDL change. It opens two connections: one carries the stream,
// the other reads column names and keys from information_schema when the log
// does not carry them (binlog_row_metadata MINIMAL, the default).
//
// The last change of each transaction carries a Position, which Resume takes
// back to resume after that transaction. Values are as binlog.Row documents
// them. A column the row image left out (binlog_row_image MINIMAL) is absent
// from its map. Names read from information_schema are today's: a table
// altered since the change was logged, with another count of columns, has
// its columns named by position, "@1", "@2" and on, as mysqlbinlog names
// them.
func ConnectCDC(ctx context.Context, config *Config, opts CDCOptions) (cdc.Source, error) {
	meta, err := ConnectConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	s := &cdcSource{meta: meta, opts: opts, decoder: binlog.NewDecoder(), columns: map[cdc.Table]*tableColumns{}}
	dump := BinlogDumpOptions{ServerID: opts.ServerID, HeartbeatPeriod: opts.HeartbeatPeriod}
	if err := s.start(ctx, &dump); err != nil {
		_ = meta.Close(ctx)
		return nil, err
	}
	stream, err := ConnectConfig(ctx, config)
	if err == nil {
		err = stream.StartBinlogDump(ctx, dump)
	}
	if err != nil {
		_ = meta.Close(ctx)
		if stream != nil {
			_ = stream.Close(ctx)
		}
		return nil, err
	}
	s.stream = stream
	return s, nil
}

// start works out where the stream begins.
func (s *cdcSource) start(ctx context.Context, dump *BinlogDumpOptions) error {
	resume := strings.TrimSpace(string(s.opts.Resume))
	if resume == "" && s.opts.GTID {
		q := "SELECT @@GLOBAL.gtid_executed"
		if s.meta.MariaDB() {
			q = "SELECT @@GLOBAL.gtid_binlog_pos"
		}
		if err := s.meta.QueryRow(ctx, q).Scan(&resume); err != nil {
			return err
		}
		if resume == "" {
			return errors.New("mysql: the server has no GTIDs yet to start a CDC source from")
		}
	}
	if resume == "" {
		p, err := binlogStatus(ctx, s.meta)
		if err != nil {
			return err
		}
		dump.File, dump.Position = p.File, p.Pos
		return nil
	}
	if gtidPosition(resume) {
		set, err := binlog.ParseGTIDSet(resume)
		if err != nil {
			return err
		}
		s.gtid = true
		s.decoder.SetGTIDSet(set)
		dump.GTIDSet = set.String()
		return nil
	}
	p, err := binlog.ParsePosition(resume)
	if err != nil {
		return err
	}
	dump.File, dump.Position = p.File, p.Pos
	return nil
}

// gtidPosition tells a GTID set from a file and offset: MariaDB's has no
// colon, and MySQL's starts with a server UUID.
func gtidPosition(p string) bool {
	head, _, found := strings.Cut(p, ":")
	if !found {
		return true
	}
	return len(head) == 36 && strings.Count(head, "-") == 4
}

// binlogStatus is where the server's binary log ends now.
func binlogStatus(ctx context.Context, c *Conn) (binlog.Position, error) {
	var err error
	for _, q := range []string{"SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"} {
		var rows *Rows
		if rows, err = c.Query(ctx, q); err != nil {
			continue
		}
		var p binlog.Position
		var found bool
		for rows.Next() {
			values, verr := rows.Values()
			if verr != nil {
				rows.Close()
				return p, verr
			}
			if len(values) >= 2 {
				p.File = asString(values[0])
				p.Pos, verr = strconv.ParseUint(asString(values[1]), 10, 64)
				found = verr == nil
			}
		}
		if err = rows.Err(); err != nil {
			return p, err
		}
		if !found {
			return p, errors.New("mysql: the server has no binary log: start it with log_bin")
		}
		return p, nil
	}
	return binlog.Position{}, err
}

func asString(v any) string {
	switch v := v.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	}
	return fmt.Sprint(v)
}

type cdcSource struct {
	stream, meta *Conn
	opts         CDCOptions
	decoder      *binlog.Decoder
	// gtid makes positions GTID sets rather than files and offsets.
	gtid bool
	// columns caches the names and keys information_schema gave, until the
	// next DDL.
	columns map[cdc.Table]*tableColumns
	// queue holds the changes read and not yet returned. The last is held
	// back until the next change or the end of its transaction, which is
	// when it is known whether it carries the transaction's Position.
	queue []cdc.Change
	ready int
	txID  string
	err   error
}

// tableColumns is what information_schema says of a table's columns.
type tableColumns struct {
	names []string
	key   []int
	// unsigned is, for an unsigned integer the log read as signed, its
	// width in bits, else 0.
	unsigned []int
}

func (s *cdcSource) Close(ctx context.Context) error {
	if s.err == nil {
		s.err = cdc.ErrClosed
	}
	var err error
	if s.stream != nil {
		err = s.stream.Close(ctx)
	}
	return errors.Join(err, s.meta.Close(ctx))
}

func (s *cdcSource) Next(ctx context.Context) (cdc.Change, error) {
	for s.ready == 0 {
		if s.err != nil {
			return cdc.Change{}, s.err
		}
		if err := s.read(ctx); err != nil {
			s.err = err
			return cdc.Change{}, err
		}
	}
	ch := s.queue[0]
	s.queue[0] = cdc.Change{}
	s.queue = s.queue[1:]
	s.ready--
	return ch, nil
}

// read decodes one event, queueing the changes it holds.
func (s *cdcSource) read(ctx context.Context) error {
	raw, err := s.stream.ReadBinlogEvent(ctx)
	if err != nil {
		return err
	}
	ev, err := s.decoder.Decode(raw)
	if err != nil {
		return err
	}
	switch e := ev.(type) {
	case *binlog.GTIDEvent:
		s.txID = e.GTID()
	case *binlog.MariaDBGTIDEvent:
		s.txID = e.GTID.String()
	case *binlog.RowsEvent:
		return s.rows(ctx, e)
	case *binlog.XIDEvent:
		s.commit(e.Head())
	case *binlog.QueryEvent:
		s.query(e)
	}
	return nil
}

// enqueue adds a change, releasing the one held back before it.
func (s *cdcSource) enqueue(ch cdc.Change) {
	s.queue = append(s.queue, ch)
	s.ready = len(s.queue) - 1
}

// commit gives the last change of a transaction its Position and releases it.
func (s *cdcSource) commit(h *binlog.Header) {
	if n := len(s.queue); n > s.ready {
		s.queue[n-1].Position = s.position()
		s.queue[n-1].Committed = time.Unix(int64(h.Timestamp), 0).UTC()
	}
	s.ready = len(s.queue)
	s.txID = ""
}

func (s *cdcSource) position() cdc.Position {
	if s.gtid {
		return cdc.Position(s.decoder.GTIDSet().String())
	}
	return cdc.Position(s.decoder.Position().String())
}

func (s *cdcSource) include(t cdc.Table) bool { return s.opts.Include == nil || s.opts.Include(t) }

func (s *cdcSource) query(e *binlog.QueryEvent) {
	if s.decoder.InTransaction() {
		return
	}
	q := strings.TrimSpace(e.Query)
	upper := strings.ToUpper(q)
	switch {
	case upper == "BEGIN", upper == "COMMIT", upper == "ROLLBACK":
		if upper != "BEGIN" {
			s.commit(e.Head())
		}
		return
	case strings.HasPrefix(upper, "XA "), strings.HasPrefix(upper, "SAVEPOINT"):
		s.commit(e.Head())
		return
	}
	// Any other statement outside a transaction is a group of its own,
	// DDL above all, and may have changed a table's columns.
	clear(s.columns)
	ch := cdc.Change{Op: cdc.DDL, Table: cdc.Table{Database: e.Schema}, Statement: q, TxID: s.txID}
	if db, table, ok := truncated(q); ok {
		ch.Op, ch.Statement = cdc.Truncate, q
		if db != "" {
			ch.Table.Database = db
		}
		ch.Table.Table = table
	}
	if s.include(ch.Table) {
		s.enqueue(ch)
	}
	s.commit(e.Head())
}

// truncated reads the table out of TRUNCATE [TABLE] [db.]name.
func truncated(q string) (db, table string, ok bool) {
	fields := strings.Fields(q)
	if len(fields) < 2 || !strings.EqualFold(fields[0], "TRUNCATE") {
		return "", "", false
	}
	name := fields[1]
	if strings.EqualFold(name, "TABLE") {
		if len(fields) < 3 {
			return "", "", false
		}
		name = fields[2]
	}
	name = strings.TrimSuffix(name, ";")
	parts := splitQualified(name)
	switch len(parts) {
	case 1:
		return "", parts[0], true
	case 2:
		return parts[0], parts[1], true
	}
	return "", "", false
}

// splitQualified splits db.name, either part maybe in backquotes.
func splitQualified(s string) []string {
	var parts []string
	var b strings.Builder
	quoted := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '`' && quoted && i+1 < len(s) && s[i+1] == '`':
			b.WriteByte('`')
			i++
		case c == '`':
			quoted = !quoted
		case c == '.' && !quoted:
			parts = append(parts, b.String())
			b.Reset()
		default:
			b.WriteByte(c)
		}
	}
	return append(parts, b.String())
}

func (s *cdcSource) rows(ctx context.Context, e *binlog.RowsEvent) error {
	t := cdc.Table{Database: e.Table.Schema, Table: e.Table.Name}
	if !s.include(t) {
		return nil
	}
	cols, err := s.tableColumns(ctx, t, e.Table)
	if err != nil {
		return err
	}
	ts := time.Unix(int64(e.Timestamp), 0).UTC()
	for _, row := range e.Rows {
		ch := cdc.Change{Table: t, TxID: s.txID, Committed: ts}
		ch.Before = cols.toMap(row.Before)
		ch.After = cols.toMap(row.After)
		switch e.Op {
		case binlog.Insert:
			ch.Op = cdc.Insert
			ch.Key = cols.keyOf(row.After)
		case binlog.Update:
			ch.Op = cdc.Update
			ch.Key = cols.keyOf(row.Before)
		case binlog.Delete:
			ch.Op = cdc.Delete
			ch.Key = cols.keyOf(row.Before)
		}
		s.enqueue(ch)
	}
	return nil
}

// tableColumns names a table's columns: from the log when it carries them,
// else from information_schema.
func (s *cdcSource) tableColumns(ctx context.Context, t cdc.Table, mapped *binlog.Table) (*tableColumns, error) {
	if mapped.FullMetadata {
		return &tableColumns{names: mapped.ColumnNames(), key: mapped.PrimaryKey}, nil
	}
	if c, ok := s.columns[t]; ok && len(c.names) == len(mapped.Columns) {
		return c, nil
	}
	rows, err := s.meta.Query(ctx, "SELECT COLUMN_NAME, COLUMN_KEY, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION", t.Database, t.Table)
	if err != nil {
		return nil, err
	}
	c := &tableColumns{}
	for rows.Next() {
		var name, key, typ string
		if err := rows.Scan(&name, &key, &typ); err != nil {
			rows.Close()
			return nil, err
		}
		if key == "PRI" {
			c.key = append(c.key, len(c.names))
		}
		c.names = append(c.names, name)
		width := 0
		if strings.Contains(strings.ToLower(typ), "unsigned") {
			width = 64
		}
		c.unsigned = append(c.unsigned, width)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(c.names) != len(mapped.Columns) {
		// The table changed since the change was logged: name by place.
		c = &tableColumns{names: make([]string, len(mapped.Columns))}
		for i := range c.names {
			c.names[i] = "@" + strconv.Itoa(i+1)
		}
	} else {
		// A log without signedness metadata reads every integer as
		// signed; information_schema says which are not.
		for i := range c.unsigned {
			if c.unsigned[i] != 0 {
				c.unsigned[i] = integerWidth(mapped.Columns[i])
			}
		}
	}
	s.columns[t] = c
	return c, nil
}

func (c *tableColumns) toMap(values []any) map[string]any {
	if values == nil {
		return nil
	}
	m := make(map[string]any, len(values))
	for i, v := range values {
		if v == binlog.Missing {
			continue
		}
		if i < len(c.unsigned) && c.unsigned[i] != 0 {
			v = toUnsigned(v, c.unsigned[i])
		}
		m[c.names[i]] = v
	}
	return m
}

// integerWidth is the width of an integer column the log read as signed,
// or 0 for any other: one the log already called unsigned, or not an integer.
func integerWidth(c binlog.Column) int {
	if c.Unsigned {
		return 0
	}
	switch c.Type {
	case binlog.TypeTiny:
		return 8
	case binlog.TypeShort:
		return 16
	case binlog.TypeInt24:
		return 24
	case binlog.TypeLong:
		return 32
	case binlog.TypeLongLong:
		return 64
	}
	return 0
}

// toUnsigned reads a signed integer of an unsigned column of the given width
// as unsigned: a negative value is the top half of the width's range.
func toUnsigned(v any, width int) any {
	i, ok := v.(int64)
	if !ok {
		return v
	}
	if width >= 64 {
		return uint64(i)
	}
	return uint64(i) & (1<<width - 1)
}

func (c *tableColumns) keyOf(values []any) map[string]any {
	if len(c.key) == 0 || values == nil {
		return nil
	}
	m := make(map[string]any, len(c.key))
	for _, i := range c.key {
		if i < len(values) && values[i] != binlog.Missing {
			v := values[i]
			if i < len(c.unsigned) && c.unsigned[i] != 0 {
				v = toUnsigned(v, c.unsigned[i])
			}
			m[c.names[i]] = v
		}
	}
	return m
}
