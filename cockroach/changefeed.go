// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package cockroach is what CockroachDB needs beyond PostgreSQL's protocol,
// which package caduceus speaks to it as its driver: connections that skip
// the protocol 3.2 handshake CockroachDB does not answer (Connect, NewPool,
// OpenDB), transactions run again on the retryable errors CockroachDB asks
// clients to handle (ExecuteTx, ExecuteSQLTx), reads of the past and from
// the nearest replica (ReadAsOf, FollowerRead), and its change data capture,
// changefeeds, as a cdc.Source (NewChangefeedSource).
package cockroach

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gsoultan/caduceus"
	"github.com/gsoultan/caduceus/cdc"
)

// ChangefeedOptions configures NewChangefeedSource.
type ChangefeedOptions struct {
	// Tables are the tables to watch, as CockroachDB names them: table,
	// schema.table or database.schema.table. At least one is required.
	Tables []string
	// Resume is a Position the source gave: reading starts after it.
	Resume cdc.Position
	// Cursor, without Resume, starts the feed at a past time, which must be
	// within the tables' garbage collection window. Otherwise the feed starts
	// now.
	Cursor time.Time
	// InitialScan emits every row the tables hold when the feed starts, as
	// inserts, before the changes. It applies only without Resume and
	// Cursor.
	InitialScan bool
	// Resolved is how often CockroachDB reports a resolved timestamp, which
	// is when the source hands on what it has received; 0 means a second.
	Resolved time.Duration
	// Options are more changefeed options, as WITH takes them, such as
	// "min_checkpoint_frequency = '1s'".
	Options []string
}

// ChangefeedSource reads a sinkless changefeed as a cdc.Source.
//
// The feed runs on a connection of its own, which the source opens and
// opens again, resuming, when it breaks. It asks for the before image
// (diff), the commit timestamp of each row (updated) and resolved
// timestamps. Changes are held until a resolved timestamp covers them, then
// handed on in commit order, so that the changes of one transaction arrive
// together with the same TxID, its commit timestamp, and each resolved
// timestamp is the Position of the last change it covers: a source resumed
// from it reads what came after, once.
//
// An insert is Insert, an update Update, both with Before (nil for an
// insert) and After; a delete is Delete with Before. Key is the primary key.
// Values are as CockroachDB writes them in JSON: numbers are json.Number,
// so that a DECIMAL or an INT8 keeps its digits, and the rest strings,
// booleans, objects and arrays.
//
// A table of several column families is watched too. Its families are put
// back together into one change per row; an update holds, in Before and
// After, the columns of the families it changed.
//
// Rangefeeds must be on: SET CLUSTER SETTING kv.rangefeed.enabled = true.
type ChangefeedSource struct {
	connString string
	opts       ChangefeedOptions
	keys       map[string][]string // table → primary key columns
	primary    map[string]string   // table → its first column family, if it has several

	conn    *caduceus.Conn
	rows    *caduceus.Rows
	stop    context.CancelFunc
	resumed hlc // the resolved timestamp the feed runs from, or zero

	held    []held // changes not yet covered by a resolved timestamp
	pending []cdc.Change
	closed  bool
}

type held struct {
	at       hlc
	seq      int
	table    string // the table's full name
	key      string // the feed's key, as it wrote it, with the table
	change   cdc.Change
	families []image // the row's column families the change touched
}

// image is one column family's columns before and after a change.
type image struct {
	family        string
	before, after map[string]any
}

// NewChangefeedSource starts a changefeed on a connection of its own to
// connString.
func NewChangefeedSource(ctx context.Context, connString string, opts ChangefeedOptions) (*ChangefeedSource, error) {
	if len(opts.Tables) == 0 {
		return nil, errors.New("cockroach: no tables to watch")
	}
	if opts.Resolved <= 0 {
		opts.Resolved = time.Second
	}
	src := &ChangefeedSource{connString: connString, opts: opts, keys: map[string][]string{}, primary: map[string]string{}}
	if opts.Resume != "" {
		at, err := parseHLC(string(opts.Resume))
		if err != nil {
			return nil, fmt.Errorf("cockroach: invalid position %q", opts.Resume)
		}
		src.resumed = at
	}
	if err := src.start(ctx); err != nil {
		return nil, err
	}
	return src, nil
}

// start opens the connection, reads the tables' keys and starts the feed.
func (src *ChangefeedSource) start(ctx context.Context) error {
	conn, err := Connect(ctx, src.connString, caduceus.Options{})
	if err != nil {
		return err
	}
	for _, t := range src.opts.Tables {
		cols, full, err := primaryKey(ctx, conn, t)
		if err != nil {
			conn.Close(context.Background())
			return err
		}
		src.keys[full] = cols
		family, err := primaryFamily(ctx, conn, t)
		if err != nil {
			conn.Close(context.Background())
			return err
		}
		src.primary[full] = family
	}
	// min_checkpoint_frequency defaults to 30s, which would hold every
	// change that long.
	every := "'" + src.opts.Resolved.String() + "'"
	// split_column_families lets the feed watch a table of several column
	// families, which it otherwise refuses; message joins the families of a
	// row back into one change. A table of one family is reported as
	// before.
	with := []string{"updated", "diff", "full_table_name", "split_column_families", "resolved = " + every, "min_checkpoint_frequency = " + every}
	switch {
	case !src.resumed.zero():
		with = append(with, "cursor = '"+src.resumed.String()+"'")
	case !src.opts.Cursor.IsZero():
		with = append(with, "cursor = '"+strconv.FormatInt(src.opts.Cursor.UnixNano(), 10)+".0000000000'")
	case src.opts.InitialScan:
		with = append(with, "initial_scan = 'yes'")
	default:
		// Start the feed at a time read before this returns, so that every
		// change committed after NewChangefeedSource returns is in it. With
		// no cursor the feed would start when the server got to the CREATE
		// CHANGEFEED, which can be after a change the caller made just after
		// the source was returned; a feed with a cursor scans nothing first.
		var now string
		if err := conn.QueryRow(ctx, "SELECT cluster_logical_timestamp()::STRING").Scan(&now); err != nil {
			conn.Close(context.Background())
			return err
		}
		with = append(with, "cursor = '"+now+"'")
	}
	with = append(with, src.opts.Options...)
	targets := make([]string, len(src.opts.Tables))
	for i, t := range src.opts.Tables {
		targets[i] = quoteName(t)
	}
	feedCtx, stop := context.WithCancel(context.Background())
	// CREATE CHANGEFEED with no INTO is a sinkless feed: its rows come back
	// on this connection, as EXPERIMENTAL CHANGEFEED FOR's did.
	rows, err := conn.Query(feedCtx, "CREATE CHANGEFEED FOR "+strings.Join(targets, ", ")+" WITH "+strings.Join(with, ", "))
	if err != nil {
		stop()
		conn.Close(context.Background())
		return err
	}
	src.conn, src.rows, src.stop = conn, rows, stop
	return nil
}

// primaryKey returns a table's primary key columns, in order, and its full
// name as the feed reports it.
func primaryKey(ctx context.Context, conn *caduceus.Conn, table string) ([]string, string, error) {
	var db, schema, name string
	if err := conn.QueryRow(ctx, `SELECT current_database(), n.nspname, c.relname
		FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE c.oid = $1::regclass`, table).Scan(&db, &schema, &name); err != nil {
		return nil, "", fmt.Errorf("cockroach: table %s: %w", table, err)
	}
	if parts := strings.Split(table, "."); len(parts) == 3 {
		db = strings.Trim(parts[0], `"`)
	}
	rows, err := conn.Query(ctx, `SELECT k.column_name
		FROM information_schema.table_constraints c
		JOIN information_schema.key_column_usage k
			ON k.constraint_catalog = c.constraint_catalog AND k.constraint_schema = c.constraint_schema
			AND k.constraint_name = c.constraint_name AND k.table_name = c.table_name
		WHERE c.constraint_type = 'PRIMARY KEY' AND c.table_schema = $1 AND c.table_name = $2
		ORDER BY k.ordinal_position`, schema, name)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, "", err
		}
		cols = append(cols, c)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	return cols, db + "." + schema + "." + name, nil
}

// primaryFamily returns the name of a table's first column family when it
// has several, as the feed reports it; "" when it has one, which the feed
// reports under the table's own name. SHOW CREATE TABLE writes the families
// in order, and only when there are several.
func primaryFamily(ctx context.Context, conn *caduceus.Conn, table string) (string, error) {
	var create string
	if err := conn.QueryRow(ctx, "SELECT create_statement FROM [SHOW CREATE TABLE "+quoteName(table)+"]").Scan(&create); err != nil {
		return "", fmt.Errorf("cockroach: table %s: %w", table, err)
	}
	return firstFamily(create), nil
}

// firstFamily reads the first FAMILY clause of a CREATE TABLE statement.
func firstFamily(create string) string {
	for line := range strings.Lines(create) {
		rest, ok := strings.CutPrefix(strings.TrimSpace(line), "FAMILY ")
		if !ok {
			continue
		}
		if strings.HasPrefix(rest, `"`) {
			var b strings.Builder
			for i := 1; i < len(rest); i++ {
				if rest[i] == '"' {
					if i+1 < len(rest) && rest[i+1] == '"' {
						b.WriteByte('"')
						i++
						continue
					}
					break
				}
				b.WriteByte(rest[i])
			}
			return b.String()
		}
		name, _, _ := strings.Cut(rest, " ")
		return name
	}
	return ""
}

// quoteName quotes each part of a dotted name that needs it. A part
// already in double quotes is kept as it is, dots and all, but only if it
// is one whole quoted name: any other quote in a name is quoted itself,
// so that no name can end its quotes early and run on as SQL.
func quoteName(name string) string {
	var parts []string
	for rest := name; ; {
		var p string
		if end := quotedPart(rest); end > 0 && (end == len(rest) || rest[end] == '.') {
			p, rest = rest[:end], rest[end:]
		} else if dot := strings.IndexByte(rest, '.'); dot >= 0 {
			p, rest = quotePart(rest[:dot]), rest[dot:]
		} else {
			p, rest = quotePart(rest), ""
		}
		parts = append(parts, p)
		if rest == "" {
			break
		}
		rest = rest[1:] // the dot
	}
	return strings.Join(parts, ".")
}

// quotedPart is the length of the double-quoted name s starts with, quotes
// doubled inside it, or 0 if it starts with none.
func quotedPart(s string) int {
	if !strings.HasPrefix(s, `"`) {
		return 0
	}
	for i := 1; i < len(s); i++ {
		if s[i] != '"' {
			continue
		}
		if i+1 < len(s) && s[i+1] == '"' {
			i++
			continue
		}
		return i + 1
	}
	return 0
}

// quotePart quotes one part unless it is plain: lower case letters, digits
// and underscores.
func quotePart(p string) string {
	plain := p != ""
	for _, r := range p {
		if !(r == '_' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9') {
			plain = false
		}
	}
	if plain {
		return p
	}
	return `"` + strings.ReplaceAll(p, `"`, `""`) + `"`
}

// Next returns the next change, waiting for one until ctx ends.
func (src *ChangefeedSource) Next(ctx context.Context) (cdc.Change, error) {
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
		if src.rows == nil {
			if err := src.start(ctx); err != nil {
				return cdc.Change{}, err
			}
		}
		if err := src.receive(ctx); err != nil {
			return cdc.Change{}, err
		}
	}
}

// receive reads the feed until a resolved timestamp releases changes, ctx
// ends, or the feed fails.
func (src *ChangefeedSource) receive(ctx context.Context) error {
	// The feed's query runs under a context of its own; ending it is how a
	// Next whose ctx ends stops waiting. The feed then starts again, from the
	// last resolved timestamp, at the next call.
	stop := context.AfterFunc(ctx, src.stop)
	defer stop()
	for len(src.pending) == 0 {
		if !src.rows.Next() {
			err := src.rows.Err()
			src.reset()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err == nil {
				err = errors.New("cockroach: the changefeed ended")
			}
			return err
		}
		raw := src.rows.RawValues()
		if len(raw) != 3 {
			src.reset()
			return fmt.Errorf("cockroach: a changefeed row of %d columns", len(raw))
		}
		if err := src.message(raw[0], raw[1], raw[2]); err != nil {
			src.reset()
			return err
		}
	}
	return nil
}

// reset drops the feed and what it held, to start again from the last
// resolved timestamp.
func (src *ChangefeedSource) reset() {
	if src.stop != nil {
		src.stop()
	}
	if src.rows != nil {
		src.rows.Close()
	}
	if src.conn != nil {
		src.conn.Close(context.Background())
	}
	src.conn, src.rows, src.stop, src.held = nil, nil, nil, nil
}

// message handles one row of the feed: a table's change, or a resolved
// timestamp when the table is NULL.
func (src *ChangefeedSource) message(table, key, value []byte) error {
	dec := json.NewDecoder(bytes.NewReader(value))
	dec.UseNumber()
	var v struct {
		After    map[string]any `json:"after"`
		Before   map[string]any `json:"before"`
		Updated  string         `json:"updated"`
		Resolved string         `json:"resolved"`
	}
	if err := dec.Decode(&v); err != nil {
		return fmt.Errorf("cockroach: changefeed value: %w", err)
	}
	if table == nil {
		at, err := parseHLC(v.Resolved)
		if err != nil {
			return fmt.Errorf("cockroach: resolved timestamp %q", v.Resolved)
		}
		src.resolve(at)
		return nil
	}
	at, err := parseHLC(v.Updated)
	if err != nil {
		return fmt.Errorf("cockroach: updated timestamp %q", v.Updated)
	}
	if !src.resumed.zero() && !src.resumed.less(at) {
		return nil // already handed on before the feed started again
	}
	name, family := src.tableOf(string(table))
	id := name + "\x00" + string(key)
	// A table of several column families is reported one family at a time,
	// each with that family's columns; the families of one row changed at
	// one time are one change, which resolve puts together.
	for i := len(src.held) - 1; i >= 0; i-- {
		if h := &src.held[i]; h.at == at && h.key == id {
			h.families = append(h.families, image{family, v.Before, v.After})
			return nil
		}
	}
	c := cdc.Change{TxID: at.String(), Committed: at.time()}
	if parts := strings.SplitN(name, ".", 3); len(parts) == 3 {
		c.Table = cdc.Table{Database: parts[0], Schema: parts[1], Table: parts[2]}
	} else {
		c.Table = cdc.Table{Table: name}
	}
	dec = json.NewDecoder(bytes.NewReader(key))
	dec.UseNumber()
	var k []any
	if err := dec.Decode(&k); err != nil {
		return fmt.Errorf("cockroach: changefeed key: %w", err)
	}
	cols := src.keys[name]
	c.Key = make(map[string]any, len(k))
	for i, x := range k {
		col := strconv.Itoa(i)
		if i < len(cols) {
			col = cols[i]
		}
		c.Key[col] = x
	}
	src.held = append(src.held, held{at: at, seq: len(src.held), table: name, key: id, change: c, families: []image{{family, v.Before, v.After}}})
	return nil
}

// assemble puts a change's column families together. The first family of a
// row is always stored while the row exists, so it alone tells an insert
// (it had no before) and a delete (it has no after) from an update; a change
// that left it alone is an update. Another family has no after when the
// update set all its columns NULL: they are NULL in After, as they are in
// Before for one that was all NULL. A family the change did not touch is
// not reported, so an update's Before and After hold only the families it
// changed.
func (src *ChangefeedSource) assemble(h held) cdc.Change {
	c := h.change
	c.Op = cdc.Update
	first := src.primary[h.table]
	for _, f := range h.families {
		if f.family == first {
			c.Op = op(f.before, f.after)
		}
	}
	for _, f := range h.families {
		c.Before = join(c.Before, f.before, f.after)
		c.After = join(c.After, f.after, f.before)
	}
	switch c.Op {
	case cdc.Insert:
		c.Before = nil
	case cdc.Delete:
		c.After = nil
	}
	return c
}

// tableOf returns the table a feed row names: the name itself, or, for a
// table of several column families, the name less the family that follows
// it.
func (src *ChangefeedSource) tableOf(name string) (table, family string) {
	if _, ok := src.keys[name]; ok {
		return name, ""
	}
	for t := range src.keys {
		if strings.HasPrefix(name, t+".") {
			return t, name[len(t)+1:]
		}
	}
	return name, ""
}

// op is the operation of a change with these images.
func op(before, after map[string]any) cdc.Op {
	switch {
	case after == nil:
		return cdc.Delete
	case before == nil:
		return cdc.Insert
	}
	return cdc.Update
}

// join adds to dst the columns of image, or, when image is nil, the columns
// of other as NULL. It returns nil only when nothing was added.
func join(dst, image, other map[string]any) map[string]any {
	if image == nil && other == nil {
		return dst
	}
	if dst == nil {
		dst = map[string]any{}
	}
	if image == nil {
		for k := range other {
			dst[k] = nil
		}
		return dst
	}
	for k, v := range image {
		dst[k] = v
	}
	return dst
}

// resolve hands on, in commit order, the changes at or before at.
func (src *ChangefeedSource) resolve(at hlc) {
	slices.SortStableFunc(src.held, func(a, b held) int { return a.at.compare(b.at) })
	n := 0
	for n < len(src.held) && !at.less(src.held[n].at) {
		n++
	}
	for _, h := range src.held[:n] {
		src.pending = append(src.pending, src.assemble(h))
	}
	src.held = append(src.held[:0], src.held[n:]...)
	if n > 0 {
		src.pending[len(src.pending)-1].Position = cdc.Position(at.String())
	}
	if src.resumed.less(at) {
		src.resumed = at
	}
}

// Close stops the feed and closes its connection.
func (src *ChangefeedSource) Close(context.Context) error {
	src.closed = true
	src.reset()
	return nil
}

var _ cdc.Source = (*ChangefeedSource)(nil)

// hlc is a hybrid logical clock timestamp: wall nanoseconds and a logical
// counter, written as "wall.logical" with ten digits of logical.
type hlc struct {
	wall    int64
	logical int64
}

func parseHLC(s string) (hlc, error) {
	wall, logical, _ := strings.Cut(s, ".")
	w, err := strconv.ParseInt(wall, 10, 64)
	if err != nil || w <= 0 {
		return hlc{}, errors.New("invalid timestamp")
	}
	var l int64
	if logical != "" {
		if l, err = strconv.ParseInt(logical, 10, 64); err != nil || l < 0 {
			return hlc{}, errors.New("invalid timestamp")
		}
	}
	return hlc{w, l}, nil
}

func (t hlc) String() string  { return fmt.Sprintf("%d.%010d", t.wall, t.logical) }
func (t hlc) zero() bool      { return t.wall == 0 && t.logical == 0 }
func (t hlc) time() time.Time { return time.Unix(0, t.wall).UTC() }

func (t hlc) compare(u hlc) int {
	if t.wall != u.wall {
		if t.wall < u.wall {
			return -1
		}
		return 1
	}
	switch {
	case t.logical < u.logical:
		return -1
	case t.logical > u.logical:
		return 1
	}
	return 0
}

func (t hlc) less(u hlc) bool { return t.compare(u) < 0 }
