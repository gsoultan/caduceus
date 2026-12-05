// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// PollOptions configures NewPollSource.
type PollOptions struct {
	// Table is the table to read, as table or database.table.
	Table string
	// Cursor are the columns, compared in order as a tuple, whose values
	// grow with every row inserted: an insertion time such as
	// DateTime64(6) DEFAULT now64(6), a sequence, or a ReplacingMergeTree's
	// version, followed by a column that tells rows of the same time apart,
	// such as the key. At least one is required.
	Cursor []string
	// Key are the columns that identify a row, for Change.Key.
	Key []string
	// Columns are the columns of After, all of them if empty.
	Columns []string
	// Replacing says the table is a ReplacingMergeTree whose rows replace
	// those of the same Key: each is a cdc.Replace rather than an Insert.
	Replacing bool
	// Deleted names a column, a ReplacingMergeTree's is_deleted, whose
	// value 1 makes a row a cdc.Delete of its key.
	Deleted string
	// Resume is a Position the source gave: reading starts after it.
	// Without it, reading starts after the rows the table holds now, or,
	// with InitialScan, at its first row.
	Resume      cdc.Position
	InitialScan bool
	// Lag holds back the rows whose first Cursor column, a time, is less
	// than Lag ago, so that an INSERT still running, or a clock a little
	// behind, does not put a row behind the cursor after it has moved on.
	Lag time.Duration
	// Interval is how long to wait between polls that find nothing; 0
	// means a second.
	Interval time.Duration
	// Batch bounds the rows one poll reads; 0 means 10000. Rows tied on
	// the cursor with the last are read with it.
	Batch int
	// Settings go with every poll, such as select_sequential_consistency
	// for a ReplicatedMergeTree read on a replica that may lag.
	Settings map[string]string
}

// PollSource reads a ClickHouse table's new rows as a cdc.Source.
//
// ClickHouse keeps no log of changes, so the source polls: it reads the
// rows whose Cursor is past the last it handed on, in the cursor's order.
// That catches every row inserted with a cursor greater than any before
// it. It does not see ALTER TABLE ... UPDATE or DELETE mutations or
// lightweight DELETEs, which change rows in place; on a ReplacingMergeTree,
// write changes as new rows instead, with a greater version, and deletes as
// rows with is_deleted = 1, and set Replacing and Deleted.
//
// Every change carries its Position, the cursor as text, so a source
// resumed from it reads on after that row.
type PollSource struct {
	connString string
	opts       PollOptions
	table      cdc.Table
	conn       *Conn
	// types are the cursor columns' types, to cast the cursor's text to.
	types   []string
	last    []string // the cursor of the last change handed on, nil before any
	pending []cdc.Change
	closed  bool
}

// NewPollSource starts reading a table on a connection of its own to
// connString.
func NewPollSource(ctx context.Context, connString string, opts PollOptions) (*PollSource, error) {
	if opts.Table == "" || len(opts.Cursor) == 0 {
		return nil, errors.New("clickhouse: a PollSource needs a Table and a Cursor")
	}
	if opts.Interval <= 0 {
		opts.Interval = time.Second
	}
	if opts.Batch <= 0 {
		opts.Batch = 10000
	}
	src := &PollSource{connString: connString, opts: opts}
	if db, name, ok := strings.Cut(opts.Table, "."); ok {
		src.table = cdc.Table{Database: unquote(db), Table: unquote(name)}
	} else {
		src.table = cdc.Table{Table: unquote(opts.Table)}
	}
	if opts.Resume != "" {
		if err := json.Unmarshal([]byte(opts.Resume), &src.last); err != nil || len(src.last) != len(opts.Cursor) {
			return nil, fmt.Errorf("clickhouse: invalid position %q", opts.Resume)
		}
	}
	if err := src.start(ctx); err != nil {
		return nil, err
	}
	if opts.Resume == "" && !opts.InitialScan {
		if err := src.skipToEnd(ctx); err != nil {
			src.Close(ctx)
			return nil, err
		}
	}
	return src, nil
}

// start connects and reads the cursor columns' types.
func (src *PollSource) start(ctx context.Context) error {
	conn, err := Connect(ctx, src.connString)
	if err != nil {
		return err
	}
	rows, err := conn.Query(src.ctx(ctx), "SELECT "+idents(src.opts.Cursor)+" FROM "+src.from()+" LIMIT 0")
	if err != nil {
		conn.Close(ctx)
		return err
	}
	src.types = src.types[:0]
	for _, c := range rows.Columns() {
		src.types = append(src.types, c.Type)
	}
	if err := rows.Close(); err != nil {
		conn.Close(ctx)
		return err
	}
	src.conn = conn
	return nil
}

// skipToEnd moves the cursor past the rows the table holds.
func (src *PollSource) skipToEnd(ctx context.Context) error {
	order := make([]string, len(src.opts.Cursor))
	for i, c := range src.opts.Cursor {
		order[i] = ident(c) + " DESC"
	}
	rows, err := src.conn.Query(src.ctx(ctx), "SELECT "+src.cursorText()+" FROM "+src.from()+src.held()+" ORDER BY "+strings.Join(order, ", ")+" LIMIT 1")
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		last := make([]string, len(src.opts.Cursor))
		if err := rows.Scan(cursorDests(last)...); err != nil {
			return err
		}
		src.last = last
	}
	return rows.Err()
}

func cursorDests(s []string) []any {
	d := make([]any, len(s))
	for i := range s {
		d[i] = &s[i]
	}
	return d
}

// ctx carries the options' settings.
func (src *PollSource) ctx(ctx context.Context) context.Context {
	if len(src.opts.Settings) == 0 {
		return ctx
	}
	return WithSettings(ctx, src.opts.Settings)
}

func (src *PollSource) from() string {
	if src.table.Database != "" {
		return ident(src.table.Database) + "." + ident(src.table.Table)
	}
	return ident(src.table.Table)
}

// cursorText selects the cursor columns as text, which a Position keeps and
// a poll casts back.
func (src *PollSource) cursorText() string {
	parts := make([]string, len(src.opts.Cursor))
	for i, c := range src.opts.Cursor {
		parts[i] = "toString(" + ident(c) + ")"
	}
	return strings.Join(parts, ", ")
}

// held is the condition that holds back the rows of the last Lag.
func (src *PollSource) held() string {
	if src.opts.Lag <= 0 {
		return ""
	}
	return " WHERE " + ident(src.opts.Cursor[0]) + " <= now64(9) - toIntervalMicrosecond(" + strconv.FormatInt(src.opts.Lag.Microseconds(), 10) + ")"
}

// Next returns the next change, waiting for one until ctx ends.
func (src *PollSource) Next(ctx context.Context) (cdc.Change, error) {
	for {
		if src.closed {
			return cdc.Change{}, cdc.ErrClosed
		}
		if len(src.pending) > 0 {
			c := src.pending[0]
			src.pending[0] = cdc.Change{}
			src.pending = src.pending[1:]
			return c, nil
		}
		if err := ctx.Err(); err != nil {
			return cdc.Change{}, err
		}
		if src.conn == nil || src.conn.IsClosed() {
			if src.conn != nil {
				src.conn.Close(ctx)
				src.conn = nil
			}
			if err := src.start(ctx); err != nil {
				return cdc.Change{}, err
			}
		}
		if err := src.poll(ctx); err != nil {
			return cdc.Change{}, err
		}
		if len(src.pending) == 0 {
			t := time.NewTimer(src.opts.Interval)
			select {
			case <-ctx.Done():
				t.Stop()
				return cdc.Change{}, ctx.Err()
			case <-t.C:
			}
		}
	}
}

// poll reads the rows after the cursor.
func (src *PollSource) poll(ctx context.Context) error {
	cols := "*"
	if len(src.opts.Columns) > 0 {
		cols = idents(src.opts.Columns)
	}
	var where []string
	var args []any
	if src.last != nil {
		casts := make([]string, len(src.last))
		for i, v := range src.last {
			casts[i] = "CAST(?, " + quoteString(src.types[i]) + ")"
			args = append(args, v)
		}
		where = append(where, "("+idents(src.opts.Cursor)+") > ("+strings.Join(casts, ", ")+")")
	}
	if h := src.held(); h != "" {
		where = append(where, strings.TrimPrefix(h, " WHERE "))
	}
	q := "SELECT " + cols + ", " + src.cursorText() + " FROM " + src.from()
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	order := idents(src.opts.Cursor)
	q += " ORDER BY " + order + " LIMIT " + strconv.Itoa(src.opts.Batch) + " WITH TIES"
	rows, err := src.conn.Query(src.ctx(ctx), q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	columns := rows.Columns()
	n := len(columns) - len(src.opts.Cursor)
	for rows.Next() {
		after := make(map[string]any, n)
		for i := range n {
			after[columns[i].Name] = rows.Value(i)
		}
		cursor := make([]string, len(src.opts.Cursor))
		for i := range cursor {
			cursor[i], _ = rows.Value(n + i).(string)
		}
		position, _ := json.Marshal(cursor)
		c := cdc.Change{Op: cdc.Insert, Table: src.table, After: after, Position: cdc.Position(position)}
		if len(src.opts.Key) > 0 {
			c.Key = make(map[string]any, len(src.opts.Key))
			for _, k := range src.opts.Key {
				c.Key[k] = after[k]
			}
		}
		if src.opts.Replacing {
			c.Op = cdc.Replace
		}
		if src.opts.Deleted != "" && isOne(after[src.opts.Deleted]) {
			c.Op, c.Before, c.After = cdc.Delete, after, nil
		}
		src.pending = append(src.pending, c)
		src.last = cursor
	}
	return rows.Err()
}

func isOne(v any) bool {
	switch x := v.(type) {
	case uint8:
		return x == 1
	case bool:
		return x
	case int8:
		return x == 1
	}
	return false
}

// Close closes the source's connection.
func (src *PollSource) Close(ctx context.Context) error {
	src.closed = true
	if src.conn != nil {
		err := src.conn.Close(ctx)
		src.conn = nil
		return err
	}
	return nil
}

var _ cdc.Source = (*PollSource)(nil)

// ident quotes an identifier unless it is already quoted.
func ident(s string) string {
	if strings.HasPrefix(s, "`") || strings.HasPrefix(s, `"`) {
		return s
	}
	return quoteIdent(s)
}

func idents(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = ident(n)
	}
	return strings.Join(q, ", ")
}

func unquote(s string) string {
	if len(s) >= 2 && (s[0] == '`' && s[len(s)-1] == '`' || s[0] == '"' && s[len(s)-1] == '"') {
		return s[1 : len(s)-1]
	}
	return s
}
