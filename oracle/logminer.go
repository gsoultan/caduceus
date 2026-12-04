// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// LogMinerOptions configures a LogMinerSource.
type LogMinerOptions struct {
	// Tables names what to read, each as "SCHEMA.TABLE", or "SCHEMA.*" for
	// every table of a schema; names are matched as stored, which is upper
	// case unless the table was created with a quoted name. Empty reads
	// every schema Oracle does not maintain itself.
	Tables []string

	// Resume is a Position a LogMinerSource returned; reading continues after
	// it. Without one, reading starts at FromSCN, or at the current SCN.
	Resume  cdc.Position
	FromSCN uint64

	// PDB, when the connection is to a container database's root, is the
	// pluggable database whose changes to read. Connected to a pluggable
	// database itself, LogMiner reads that one and PDB is ignored.
	PDB string

	// PollInterval is how long to wait when there is nothing new. Zero means
	// one second.
	PollInterval time.Duration

	// WindowSize is how many SCNs each LogMiner session reads at most. Zero
	// means 500000.
	WindowSize uint64
}

// LogMinerSource reads committed changes with LogMiner, Oracle's redo log
// reader, as a cdc.Source.
//
// The database must keep supplemental log data:
//
//	ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;                    -- in the root
//	ALTER TABLE app.orders ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
//
// Without the second, an update's Before and a delete's row hold only the
// key, and an update's After only the key and what changed. To read across
// log switches without gaps the database should be in ARCHIVELOG mode.
//
// The user needs CREATE SESSION, LOGMINING, SELECT ANY TRANSACTION,
// SELECT_CATALOG_ROLE (or SELECT on V_$DATABASE, V_$LOG, V_$LOGFILE,
// V_$ARCHIVED_LOG and V_$LOGMNR_CONTENTS), EXECUTE on DBMS_LOGMNR, and
// SELECT on the tables' dictionary views; connected to a pluggable database,
// a common user granted those in it.
//
// Changes come a transaction at a time when it commits: Insert, Update,
// Delete, Truncate (from TRUNCATE TABLE) and DDL. Values are as Query
// returns the column's type; LOB values are included when LogMiner gives
// them inline, and left out of the row otherwise. TxID is the transaction
// id in hex; Committed is the commit time to the second. Position is set on
// the last change of each transaction.
type LogMinerSource struct {
	c       *Conn
	opts    LogMinerOptions
	pdbMode bool
	pdb     string

	scn        uint64 // mined up to and including
	lastCommit uint64 // transactions committed at or before this were delivered
	open       map[string]*mineTx
	ready      []cdc.Change
	meta       map[string]*tableMeta
	filter     string
	filterArgs []any
	exclude    []string

	mu     sync.Mutex
	closed bool
	err    error
}

type mineTx struct {
	start   uint64
	changes []minedChange
}

type minedChange struct {
	ch    cdc.Change
	rowID string
}

type tableMeta struct {
	cols   []columnMeta
	byName map[string]*columnMeta
	byCol  map[string]*columnMeta // "COL n"
	key    []string
}

// NewLogMinerSource starts reading changes. The connection is the source's
// from then on.
func NewLogMinerSource(ctx context.Context, conn *Conn, opts LogMinerOptions) (*LogMinerSource, error) {
	if opts.PollInterval <= 0 {
		opts.PollInterval = time.Second
	}
	if opts.WindowSize == 0 {
		opts.WindowSize = 500000
	}
	s := &LogMinerSource{c: conn, opts: opts, open: map[string]*mineTx{}, meta: map[string]*tableMeta{}}
	var cdb, con string
	if err := conn.QueryRow(ctx, "SELECT CDB, SYS_CONTEXT('USERENV', 'CON_NAME') FROM V$DATABASE").Scan(&cdb, &con); err != nil {
		return nil, err
	}
	s.pdbMode = cdb == "YES" && con != "CDB$ROOT"
	if s.pdbMode {
		s.pdb = con
	} else if cdb == "YES" {
		s.pdb = strings.ToUpper(opts.PDB)
	}
	if s.pdb != "" && !s.pdbMode {
		return nil, errors.New("oracle: reading a pluggable database from the root is not supported; connect to the pluggable database with a common user")
	}
	for _, stmt := range []string{
		"ALTER SESSION SET NLS_DATE_FORMAT = '" + nlsDate + "'",
		"ALTER SESSION SET NLS_TIMESTAMP_FORMAT = '" + nlsTimestamp + "'",
		"ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = '" + nlsTimestampTZ + "'",
		"ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'",
		"ALTER SESSION SET TIME_ZONE = '+00:00'",
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return nil, err
		}
	}
	if err := s.buildFilter(ctx); err != nil {
		return nil, err
	}
	switch {
	case opts.Resume != "":
		restart, commit, ok := strings.Cut(string(opts.Resume), ":")
		var err1, err2 error
		var r uint64
		r, err1 = strconv.ParseUint(restart, 10, 64)
		s.lastCommit, err2 = strconv.ParseUint(commit, 10, 64)
		if !ok || err1 != nil || err2 != nil || r == 0 {
			return nil, fmt.Errorf("oracle: invalid LogMiner position %q", opts.Resume)
		}
		s.scn = r - 1
	case opts.FromSCN > 0:
		s.scn = opts.FromSCN - 1
		s.lastCommit = s.scn
	default:
		if err := conn.QueryRow(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&s.scn); err != nil {
			return nil, err
		}
		s.lastCommit = s.scn
	}
	return s, nil
}

// buildFilter turns Tables into the condition on V$LOGMNR_CONTENTS.
func (s *LogMinerSource) buildFilter(ctx context.Context) error {
	if len(s.opts.Tables) == 0 {
		rows, err := s.c.Query(ctx, "SELECT USERNAME FROM ALL_USERS WHERE ORACLE_MAINTAINED = 'Y'")
		if err != nil {
			return err
		}
		for rows.Next() {
			var u string
			if err := rows.Scan(&u); err != nil {
				return err
			}
			s.exclude = append(s.exclude, u)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		s.filter = "SEG_OWNER IS NOT NULL"
		return nil
	}
	var conds []string
	for _, t := range s.opts.Tables {
		schema, table, ok := strings.Cut(t, ".")
		if !ok || schema == "" || table == "" {
			return fmt.Errorf("oracle: table %q is not SCHEMA.TABLE or SCHEMA.*", t)
		}
		n := len(s.filterArgs)
		if table == "*" {
			conds = append(conds, fmt.Sprintf("SEG_OWNER = :%d", n+1))
			s.filterArgs = append(s.filterArgs, schema)
		} else {
			conds = append(conds, fmt.Sprintf("(SEG_OWNER = :%d AND TABLE_NAME = :%d)", n+1, n+2))
			s.filterArgs = append(s.filterArgs, schema, table)
		}
	}
	s.filter = "(" + strings.Join(conds, " OR ") + ")"
	return nil
}

func (s *LogMinerSource) excluded(owner string) bool {
	for _, u := range s.exclude {
		if u == owner {
			return true
		}
	}
	return false
}

// Next returns the next change.
func (s *LogMinerSource) Next(ctx context.Context) (cdc.Change, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return cdc.Change{}, cdc.ErrClosed
	}
	if s.err != nil {
		return cdc.Change{}, s.err
	}
	for len(s.ready) == 0 {
		progressed, err := s.mine(ctx)
		if err != nil {
			if ctx.Err() == nil {
				s.err = err
			}
			return cdc.Change{}, err
		}
		if len(s.ready) > 0 {
			break
		}
		if !progressed {
			t := time.NewTimer(s.opts.PollInterval)
			select {
			case <-ctx.Done():
				t.Stop()
				return cdc.Change{}, ctx.Err()
			case <-t.C:
			}
		}
	}
	ch := s.ready[0]
	s.ready[0] = cdc.Change{}
	s.ready = s.ready[1:]
	return ch, nil
}

// Close stops reading and closes the connection.
func (s *LogMinerSource) Close(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.c.Close(ctx)
}

// mine reads the next window of redo. It reports whether the window moved.
func (s *LogMinerSource) mine(ctx context.Context) (bool, error) {
	c := s.c
	var current uint64
	if err := c.QueryRow(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&current); err != nil {
		return false, err
	}
	if current <= s.scn+1 {
		return false, nil
	}
	start := s.scn + 1
	end := min(current, s.scn+s.opts.WindowSize)
	if !s.pdbMode {
		if err := s.addLogs(ctx, start); err != nil {
			return false, err
		}
	}
	_, err := c.Exec(ctx, `BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => :1, ENDSCN => :2,
		OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + DBMS_LOGMNR.NO_ROWID_IN_STMT + DBMS_LOGMNR.NO_SQL_DELIMITER); END;`, start, end)
	if err != nil {
		return false, err
	}
	defer c.Exec(context.WithoutCancel(ctx), "BEGIN DBMS_LOGMNR.END_LOGMNR; END;")
	args := append([]any{start, end}, s.filterArgs...)
	rows, err := c.Query(ctx, `SELECT SCN, OPERATION_CODE, RAWTOHEX(XID), SEG_OWNER, TABLE_NAME, SQL_REDO, CSF, ROLLBACK, ROW_ID, TIMESTAMP, SRC_CON_NAME
		FROM V$LOGMNR_CONTENTS
		WHERE SCN >= :1 AND SCN <= :2 AND (OPERATION_CODE IN (6, 7, 36) OR (OPERATION_CODE IN (1, 2, 3, 5) AND `+s.filter+`))`, args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var redo strings.Builder
	for rows.Next() {
		var (
			scn      uint64
			op       int
			xid      string
			owner    *string
			table    *string
			sql      *string
			csf      int
			rollback int
			rowID    *string
			ts       time.Time
			con      *string
		)
		if err := rows.Scan(&scn, &op, &xid, &owner, &table, &sql, &csf, &rollback, &rowID, &ts, &con); err != nil {
			return false, err
		}
		if sql != nil {
			redo.WriteString(*sql)
		}
		if csf == 1 {
			continue // the statement continues in the next row
		}
		text := redo.String()
		redo.Reset()
		if err := s.row(ctx, scn, op, xid, deref(owner), deref(table), text, rollback == 1, deref(rowID), ts, deref(con)); err != nil {
			return false, err
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	s.scn = end
	return true, nil
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// addLogs adds the online and archived logs that hold redo from start on.
func (s *LogMinerSource) addLogs(ctx context.Context, start uint64) error {
	rows, err := s.c.Query(ctx, `SELECT MIN(NAME), FIRST_CHANGE# FROM (
			SELECT F.MEMBER NAME, L.FIRST_CHANGE#, L.NEXT_CHANGE# FROM V$LOG L JOIN V$LOGFILE F ON F.GROUP# = L.GROUP#
			WHERE L.STATUS <> 'UNUSED' AND F.TYPE = 'ONLINE'
			UNION ALL
			SELECT NAME, FIRST_CHANGE#, NEXT_CHANGE# FROM V$ARCHIVED_LOG
			WHERE NAME IS NOT NULL AND DELETED = 'NO' AND STATUS = 'A' AND STANDBY_DEST = 'NO'
		) WHERE NEXT_CHANGE# > :1 GROUP BY FIRST_CHANGE# ORDER BY FIRST_CHANGE#`, start)
	if err != nil {
		return err
	}
	var names []string
	var first []uint64
	for rows.Next() {
		var n string
		var f uint64
		if err := rows.Scan(&n, &f); err != nil {
			return err
		}
		names = append(names, n)
		first = append(first, f)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(names) == 0 || first[0] > start {
		return fmt.Errorf("oracle: the redo from SCN %d is no longer in the online or archived logs", start)
	}
	for i, n := range names {
		opt := "DBMS_LOGMNR.ADDFILE"
		if i == 0 {
			opt = "DBMS_LOGMNR.NEW"
		}
		if _, err := s.c.Exec(ctx, "BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :1, OPTIONS => "+opt+"); END;", n); err != nil {
			return err
		}
	}
	return nil
}

// row handles one row of V$LOGMNR_CONTENTS.
func (s *LogMinerSource) row(ctx context.Context, scn uint64, op int, xid, owner, table, sql string, rollback bool,
	rowID string, ts time.Time, con string) error {
	switch op {
	case 6: // START
		if _, ok := s.open[xid]; !ok {
			s.open[xid] = &mineTx{start: scn}
		}
		return nil
	case 36: // ROLLBACK
		delete(s.open, xid)
		return nil
	case 7: // COMMIT
		tx := s.open[xid]
		delete(s.open, xid)
		if tx == nil || len(tx.changes) == 0 || scn <= s.lastCommit {
			return nil
		}
		s.lastCommit = scn
		restart := scn
		for _, o := range s.open {
			restart = min(restart, o.start)
		}
		pos := cdc.Position(strconv.FormatUint(restart, 10) + ":" + strconv.FormatUint(scn, 10))
		for i := range tx.changes {
			ch := tx.changes[i].ch
			ch.TxID = xid
			ch.Committed = ts
			if i == len(tx.changes)-1 {
				ch.Position = pos
			}
			s.ready = append(s.ready, ch)
		}
		return nil
	}
	if owner == "" || s.excluded(owner) {
		return nil
	}
	tx := s.open[xid]
	if tx == nil {
		tx = &mineTx{start: scn}
		s.open[xid] = tx
	}
	if rollback {
		// The undo of an earlier change of the transaction, rolled back to a
		// savepoint or by a failed statement: drop that change. It names the
		// row by its id, which the redo of an insert does not carry, so an
		// undone insert is the transaction's latest unmatched insert into
		// the table.
		for i := len(tx.changes) - 1; i >= 0; i-- {
			if rowID != zeroRowID && tx.changes[i].rowID == rowID {
				tx.changes = append(tx.changes[:i], tx.changes[i+1:]...)
				return nil
			}
		}
		if op == 2 {
			for i := len(tx.changes) - 1; i >= 0; i-- {
				p := &tx.changes[i]
				if p.ch.Op == cdc.Insert && p.ch.Table.Schema == owner && p.ch.Table.Table == table && p.rowID == zeroRowID {
					tx.changes = append(tx.changes[:i], tx.changes[i+1:]...)
					return nil
				}
			}
		}
		return nil
	}
	name := cdc.Table{Database: con, Schema: owner, Table: table}
	if op == 5 { // DDL
		delete(s.meta, owner+"."+table)
		ch := cdc.Change{Op: cdc.DDL, Table: name, Statement: sql}
		if f := strings.Fields(sql); len(f) >= 2 && strings.EqualFold(f[0], "TRUNCATE") && strings.EqualFold(f[1], "TABLE") {
			ch.Op = cdc.Truncate
		}
		tx.changes = append(tx.changes, minedChange{ch: ch, rowID: rowID})
		return nil
	}
	st, err := parseRedo(sql)
	if err != nil {
		return fmt.Errorf("%w: %.200s", err, sql)
	}
	meta, err := s.tableMeta(ctx, owner, table)
	if err != nil {
		return err
	}
	values := func(pairs []redoPair) (map[string]any, error) {
		m := make(map[string]any, len(pairs))
		for _, p := range pairs {
			col := meta.byName[p.col]
			if col == nil {
				col = meta.byCol[p.col]
			}
			v, err := convertRedo(col, p.val, s.c.nego.charset, s.c.nego.ncharset)
			if errors.Is(err, errSkip) {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("oracle: column %s of %s.%s: %w", p.col, owner, table, err)
			}
			n := p.col
			if col != nil {
				n = col.name
			}
			m[n] = v
		}
		return m, nil
	}
	var ch cdc.Change
	ch.Table = name
	switch st.op {
	case 'I':
		ch.Op = cdc.Insert
		if ch.After, err = values(st.set); err != nil {
			return err
		}
	case 'U':
		ch.Op = cdc.Update
		if ch.Before, err = values(st.where); err != nil {
			return err
		}
		set, err := values(st.set)
		if err != nil {
			return err
		}
		ch.After = make(map[string]any, len(ch.Before)+len(set))
		for k, v := range ch.Before {
			ch.After[k] = v
		}
		for k, v := range set {
			ch.After[k] = v
		}
	case 'D':
		ch.Op = cdc.Delete
		if ch.Before, err = values(st.where); err != nil {
			return err
		}
	}
	row := ch.After
	if row == nil {
		row = ch.Before
	}
	if len(meta.key) > 0 {
		ch.Key = make(map[string]any, len(meta.key))
		for _, k := range meta.key {
			if v, ok := row[k]; ok {
				ch.Key[k] = v
			}
		}
	}
	// A LOB written inline right after its row's insert comes as an update
	// of that row: fold it into the insert.
	if ch.Op == cdc.Update && len(tx.changes) > 0 && len(ch.Key) > 0 {
		prev := &tx.changes[len(tx.changes)-1].ch
		if prev.Op == cdc.Insert && prev.Table == ch.Table && sameKey(prev.Key, ch.Key) && lobOnly(meta, st.set) {
			for k, v := range ch.After {
				if _, ok := prev.After[k]; !ok {
					prev.After[k] = v
				}
			}
			tx.changes[len(tx.changes)-1].rowID = rowID
			return nil
		}
	}
	tx.changes = append(tx.changes, minedChange{ch: ch, rowID: rowID})
	return nil
}

// zeroRowID is the row id LogMiner gives an insert.
const zeroRowID = "AAAAAAAAAAAAAAAAAA"

func sameKey(a, b map[string]any) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if fmt.Sprint(b[k]) != fmt.Sprint(v) {
			return false
		}
	}
	return true
}

func lobOnly(meta *tableMeta, set []redoPair) bool {
	for _, p := range set {
		col := meta.byName[p.col]
		if col == nil {
			return false
		}
		if c := col.typeCode(); c != typeCLOB && c != typeBLOB {
			return false
		}
	}
	return true
}

// tableMeta reads a table's columns and primary key.
func (s *LogMinerSource) tableMeta(ctx context.Context, owner, table string) (*tableMeta, error) {
	k := owner + "." + table
	if m := s.meta[k]; m != nil {
		return m, nil
	}
	m := &tableMeta{byName: map[string]*columnMeta{}, byCol: map[string]*columnMeta{}}
	rows, err := s.c.Query(ctx, `SELECT COLUMN_NAME, DATA_TYPE, NVL(SEGMENT_COLUMN_ID, 0), CHARACTER_SET_NAME
		FROM ALL_TAB_COLS WHERE OWNER = :1 AND TABLE_NAME = :2 ORDER BY SEGMENT_COLUMN_ID`, owner, table)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var cm columnMeta
		var cs *string
		if err := rows.Scan(&cm.name, &cm.dataType, &cm.segmentID, &cs); err != nil {
			return nil, err
		}
		cm.charsetNC = cs != nil && *cs == "NCHAR_CS"
		m.cols = append(m.cols, cm)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range m.cols {
		cm := &m.cols[i]
		m.byName[cm.name] = cm
		if cm.segmentID > 0 {
			m.byCol["COL "+strconv.Itoa(cm.segmentID)] = cm
		}
	}
	rows, err = s.c.Query(ctx, `SELECT CC.COLUMN_NAME FROM ALL_CONSTRAINTS C
		JOIN ALL_CONS_COLUMNS CC ON CC.OWNER = C.OWNER AND CC.CONSTRAINT_NAME = C.CONSTRAINT_NAME
		WHERE C.OWNER = :1 AND C.TABLE_NAME = :2 AND C.CONSTRAINT_TYPE = 'P' ORDER BY CC.POSITION`, owner, table)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, err
		}
		m.key = append(m.key, col)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	s.meta[k] = m
	return m, nil
}
