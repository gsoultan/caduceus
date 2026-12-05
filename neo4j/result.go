// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// TxConfig is how a transaction, or an auto-commit query, runs.
type TxConfig struct {
	// Database is the database it runs in; empty means the connection's,
	// Config.Database, or else the user's home database.
	Database string
	// Bookmarks make it wait until the server has seen the transactions
	// that produced them, for reading one's own writes across connections.
	Bookmarks []string
	// ReadOnly lets a cluster run it on a follower or read replica.
	ReadOnly bool
	// Timeout, if positive, has the server terminate it after this long.
	Timeout time.Duration
	// Metadata is attached to it, shown by SHOW TRANSACTIONS and in the
	// query log.
	Metadata map[string]any
	// ImpersonatedUser runs it as another user, for a user allowed to
	// impersonate.
	ImpersonatedUser string
}

// extra is the map BEGIN, or RUN for an auto-commit query, carries.
func (c *Conn) extra(config *TxConfig) map[string]any {
	extra := map[string]any{}
	db := c.config.Database
	if config != nil && config.Database != "" {
		db = config.Database
	}
	if db != "" {
		extra["db"] = db
	}
	if config == nil {
		return extra
	}
	if len(config.Bookmarks) > 0 {
		bookmarks := make([]any, len(config.Bookmarks))
		for i, b := range config.Bookmarks {
			bookmarks[i] = b
		}
		extra["bookmarks"] = bookmarks
	}
	if config.ReadOnly {
		extra["mode"] = "r"
	}
	if config.Timeout > 0 {
		extra["tx_timeout"] = max(int64(1), config.Timeout.Milliseconds())
	}
	if len(config.Metadata) > 0 {
		extra["tx_metadata"] = config.Metadata
	}
	if config.ImpersonatedUser != "" {
		extra["imp_user"] = config.ImpersonatedUser
	}
	return extra
}

// Run runs an auto-commit query: one that commits by itself once its result
// is read to the end. params may be nil.
//
// The result must be read to the end or closed before the connection runs
// anything else.
func (c *Conn) Run(ctx context.Context, query string, params map[string]any) (*Result, error) {
	return c.RunWithConfig(ctx, query, params, TxConfig{})
}

// RunWithConfig runs an auto-commit query as config says.
func (c *Conn) RunWithConfig(ctx context.Context, query string, params map[string]any, config TxConfig) (*Result, error) {
	if c.result != nil || c.tx != nil {
		return nil, ErrBusy
	}
	return c.run(ctx, query, params, c.extra(&config), nil)
}

// run sends RUN and the first PULL, and reads RUN's answer. extra is nil in
// a transaction.
func (c *Conn) run(ctx context.Context, query string, params map[string]any, extra map[string]any, tx *Tx) (*Result, error) {
	if err := c.begin(ctx); err != nil {
		return nil, err
	}
	r, err := c.sendRun(query, params, extra, tx)
	if err != nil {
		return nil, c.end(err)
	}
	c.w.finish(c.netConn)
	return r, nil
}

func (c *Conn) sendRun(query string, params map[string]any, extra map[string]any, tx *Tx) (*Result, error) {
	if extra == nil {
		extra = map[string]any{}
	}
	start := len(c.out)
	err := c.message(msgRun, 3, func(p *packer) error {
		p.string(query)
		if params == nil {
			p.mapHeader(0)
		} else if err := p.value(params, 0); err != nil {
			return err
		}
		return p.anyMap(extra)
	})
	if err != nil {
		c.out = c.out[:start]
		return nil, err
	}
	fetch := c.config.fetchSize()
	_ = c.message(msgPull, 1, func(p *packer) error { return p.anyMap(map[string]any{"n": fetch}) })
	if err := c.flush(); err != nil {
		return nil, err
	}
	sent := time.Now()
	owed := 2 // RUN's and PULL's
	if tx != nil && tx.beginOwed {
		tx.beginOwed = false
		if _, err := c.summary(); err != nil {
			return nil, c.failed(err, owed, tx)
		}
	}
	meta, err := c.summary()
	if err != nil {
		return nil, c.failed(err, owed-1, tx)
	}
	r := &Result{conn: c, tx: tx, fetch: fetch, sent: sent, pulling: true}
	if fields, ok := meta["fields"].([]any); ok {
		r.keys = make([]string, len(fields))
		for i, f := range fields {
			if r.keys[i], ok = f.(string); !ok {
				return nil, fmt.Errorf("%w: a field name is not a string", ErrProtocol)
			}
		}
	}
	r.index = make(map[string]int, len(r.keys))
	for i, k := range r.keys {
		r.index[k] = i
	}
	if t, ok := meta["t_first"].(int64); ok {
		r.summary.ResultAvailableAfter = time.Duration(t) * time.Millisecond
	}
	c.result = r
	return r, nil
}

// failed handles an error reading a response: a FAILURE has the
// connection recovered, the owed responses read and RESET sent, and kills
// the transaction it happened in, which the server has rolled back. Any
// other error is returned for end to close the connection over.
func (c *Conn) failed(err error, owed int, tx *Tx) error {
	var serverErr *Error
	if !errors.As(err, &serverErr) {
		return err
	}
	if tx != nil {
		tx.done = true
		tx.err = err
		if c.tx == tx {
			c.tx = nil
		}
	}
	if rerr := c.recover(owed); rerr != nil {
		return rerr
	}
	return err
}

// Result is the stream of a query's records. Read it with Next and Record,
// or Scan, then check Err; Close discards what was not read. A result keeps
// its connection until it is read to the end or closed.
type Result struct {
	conn  *Conn
	tx    *Tx
	fetch int64
	sent  time.Time

	keys  []string
	index map[string]int

	record   *Record
	buffered []*Record
	more     bool // the last PULL said there are more records to pull
	pulling  bool // a PULL is outstanding
	done     bool
	err      error
	summary  Summary
	onClose  func()
	closedFn bool
}

// Summary is what the server says of a query once its result is read: the
// changes it made, its kind, and the bookmark of the transaction it
// committed, for an auto-commit query.
type Summary struct {
	// QueryType is r (read), w (write), rw (read and write) or s (schema).
	QueryType string
	// Counters are the changes made, such as nodes-created and
	// properties-set, those that are not zero.
	Counters map[string]int64
	// Bookmark is set for an auto-commit query.
	Bookmark string
	// Database is the database it ran in.
	Database string
	// ResultAvailableAfter is how long the server took to have the first
	// record ready, and ResultConsumedAfter how long until the last was.
	ResultAvailableAfter time.Duration
	ResultConsumedAfter  time.Duration
	// Notifications are the warnings and hints the server gave about the
	// query, each a map as the server sent it.
	Notifications []map[string]any
}

// Keys are the names of the columns.
func (r *Result) Keys() []string { return r.keys }

// Next advances to the next record, reporting false at the end or on an
// error, which Err then returns. Reaching the end gives the connection
// back.
func (r *Result) Next(ctx context.Context) bool {
	if r.done {
		return false
	}
	if len(r.buffered) > 0 {
		r.record, r.buffered = r.buffered[0], r.buffered[1:]
		return true
	}
	if r.conn.result != r {
		// Buffered to the end and handed over; nothing more is coming.
		r.finish(nil)
		return false
	}
	if err := r.conn.begin(ctx); err != nil {
		r.finish(err)
		return false
	}
	record, err := r.nextRecord()
	err = r.conn.end(err)
	if err != nil {
		r.finish(err)
		return false
	}
	if record == nil {
		r.finish(nil)
		return false
	}
	r.record = record
	return true
}

// nextRecord reads the next record from the server, pulling more as the
// server says there are; nil at the end.
func (r *Result) nextRecord() (*Record, error) {
	c := r.conn
	for {
		if !r.pulling {
			if !r.more {
				return nil, nil
			}
			if err := c.message(msgPull, 1, func(p *packer) error {
				return p.anyMap(map[string]any{"n": r.fetch, "qid": int64(-1)})
			}); err != nil {
				return nil, err
			}
			if err := c.flush(); err != nil {
				return nil, err
			}
			r.pulling = true
		}
		tag, u, err := c.read()
		if err != nil {
			return nil, err
		}
		if tag == msgRecord {
			v, err := u.value(0)
			if err != nil {
				return nil, err
			}
			values, ok := v.([]any)
			if !ok || len(values) != len(r.keys) {
				return nil, fmt.Errorf("%w: a record of %d values for %d fields", ErrProtocol, len(values), len(r.keys))
			}
			return &Record{Keys: r.keys, Values: values, index: r.index}, nil
		}
		r.pulling = false
		meta, err := c.response(tag, u)
		if err != nil {
			return nil, c.failed(err, 0, r.tx)
		}
		if more, _ := meta["has_more"].(bool); more {
			r.more = true
			continue
		}
		r.more = false
		r.summarize(meta)
		return nil, nil
	}
}

func (r *Result) summarize(meta map[string]any) {
	s := &r.summary
	s.QueryType, _ = meta["type"].(string)
	s.Database, _ = meta["db"].(string)
	if b, ok := meta["bookmark"].(string); ok && b != "" {
		s.Bookmark = b
		r.conn.bookmark = b
	}
	if t, ok := meta["t_last"].(int64); ok {
		s.ResultConsumedAfter = time.Duration(t) * time.Millisecond
	}
	if stats, ok := meta["stats"].(map[string]any); ok {
		s.Counters = make(map[string]int64, len(stats))
		for k, v := range stats {
			switch v := v.(type) {
			case int64:
				s.Counters[k] = v
			case bool:
				if v {
					s.Counters[k] = 1
				}
			}
		}
	}
	if notes, ok := meta["notifications"].([]any); ok {
		for _, n := range notes {
			if m, ok := n.(map[string]any); ok {
				s.Notifications = append(s.Notifications, m)
			}
		}
	}
}

// finish ends the result, giving the connection back.
func (r *Result) finish(err error) {
	if r.done {
		return
	}
	r.done = true
	r.record = nil
	if r.err == nil {
		r.err = err
	}
	if r.conn.result == r {
		r.conn.result = nil
	}
	if r.onClose != nil && !r.closedFn {
		r.closedFn = true
		r.onClose()
	}
}

// Record is the current record, valid until the next call to Next.
func (r *Result) Record() *Record { return r.record }

// Scan copies the current record's values into dest, one per column; see
// Record.Scan.
func (r *Result) Scan(dest ...any) error {
	if r.record == nil {
		return fmt.Errorf("neo4j: Scan called without a record; call Next first")
	}
	return r.record.Scan(dest...)
}

// Err is the error that ended the result, if any.
func (r *Result) Err() error { return r.err }

// Summary is what the server said of the query; it is complete once the
// result has been read to the end.
func (r *Result) Summary() Summary { return r.summary }

// Close discards the records not read, reading those already on their way
// and having the server drop the rest, and gives the connection back. It
// returns the error that ended the result, if any.
func (r *Result) Close(ctx context.Context) error {
	if r.done {
		return r.err
	}
	if r.conn.result == r {
		if err := r.conn.begin(ctx); err != nil {
			r.finish(err)
			return r.err
		}
		r.finish(r.conn.end(r.discard()))
		return r.err
	}
	r.finish(nil)
	return r.err
}

// discard reads the records of the outstanding PULL and has the server
// drop the rest.
func (r *Result) discard() error {
	c := r.conn
	for r.pulling {
		tag, u, err := c.read()
		if err != nil {
			return err
		}
		if tag == msgRecord {
			continue
		}
		r.pulling = false
		meta, err := c.response(tag, u)
		if err != nil {
			return c.failed(err, 0, r.tx)
		}
		r.more, _ = meta["has_more"].(bool)
		if !r.more {
			r.summarize(meta)
		}
	}
	if !r.more {
		return nil
	}
	if err := c.message(msgDiscard, 1, func(p *packer) error {
		return p.anyMap(map[string]any{"n": int64(-1), "qid": int64(-1)})
	}); err != nil {
		return err
	}
	if err := c.flush(); err != nil {
		return err
	}
	r.more = false
	meta, err := c.summary()
	if err != nil {
		return c.failed(err, 0, r.tx)
	}
	r.summarize(meta)
	return nil
}

// buffer reads the rest of the result into memory and lets go of the
// connection, so a transaction can run its next query while this one's
// records are still to be read.
func (r *Result) buffer(ctx context.Context) error {
	if r.done || r.conn.result != r {
		return nil
	}
	if err := r.conn.begin(ctx); err != nil {
		r.finish(err)
		return err
	}
	var err error
	for {
		var record *Record
		record, err = r.nextRecord()
		if err != nil || record == nil {
			break
		}
		r.buffered = append(r.buffered, record)
	}
	err = r.conn.end(err)
	if r.conn.result == r {
		r.conn.result = nil
	}
	if err != nil {
		r.err = err
	}
	if len(r.buffered) == 0 {
		r.finish(err)
	}
	return err
}

// Single reads the one record the result should have, and closes it:
// ErrNoRows for none, ErrTooManyRows for more.
func (r *Result) Single(ctx context.Context) (*Record, error) {
	if !r.Next(ctx) {
		if err := r.Close(ctx); err != nil {
			return nil, err
		}
		return nil, ErrNoRows
	}
	record := r.record
	if r.Next(ctx) {
		_ = r.Close(ctx)
		return nil, ErrTooManyRows
	}
	if err := r.Close(ctx); err != nil {
		return nil, err
	}
	return record, nil
}

// Collect reads every record and closes the result.
func (r *Result) Collect(ctx context.Context) ([]*Record, error) {
	var records []*Record
	for r.Next(ctx) {
		records = append(records, r.record)
	}
	if err := r.Close(ctx); err != nil {
		return nil, err
	}
	return records, nil
}

// Consume discards the records and returns the summary.
func (r *Result) Consume(ctx context.Context) (Summary, error) {
	err := r.Close(ctx)
	return r.summary, err
}
