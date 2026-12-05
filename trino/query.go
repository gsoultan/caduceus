// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/jsontok"
)

var statementSeq atomic.Uint64

// Query runs a statement and returns its rows. Arguments replace ? markers:
// the statement is prepared under a name of its own, in the request's
// headers, and run with EXECUTE ... USING, the arguments written as SQL
// literals (see Literal for the types that can be).
//
// The query runs until its rows are read or closed; closing the rows, or
// cancelling ctx, cancels the query on the coordinator.
func (c *Client) Query(ctx context.Context, sql string, args ...any) (*Rows, error) {
	var prepared map[string]string
	if len(args) > 0 {
		name := "caduceus_" + itoa(statementSeq.Add(1))
		using, err := literals(args)
		if err != nil {
			return nil, err
		}
		prepared = map[string]string{name: sql}
		sql = "EXECUTE " + name + " USING " + using
	}
	h := http.Header{}
	c.header(h, prepared)
	h.Set("Content-Type", "text/plain; charset=utf-8")
	r := &Rows{c: c, ctx: ctx}
	resp, err := c.do(ctx, http.MethodPost, c.base.String()+"/v1/statement", []byte(sql), h)
	if err != nil {
		return nil, err
	}
	r.page(resp)
	// Wait for the columns, or the end, so that a query that fails to plan
	// fails here, and Columns has its answer.
	for r.columns == nil && r.err == nil && r.nextURI != "" {
		if err := r.fetch(); err != nil {
			r.Close()
			return nil, err
		}
	}
	if r.err != nil {
		err := r.err
		r.Close()
		return nil, err
	}
	return r, nil
}

// Exec runs a statement whose rows do not matter, such as INSERT or
// CREATE TABLE, and returns the number of rows it changed, or -1 when the
// statement does not count them.
func (c *Client) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	rows, err := c.Query(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	for rows.Next() {
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	return rows.UpdateCount(), nil
}

// Rows are the rows of a query, fetched a page at a time as Next asks for
// them. Rows are not safe for concurrent use.
type Rows struct {
	c       *Client
	ctx     context.Context
	queryID string
	nextURI string
	columns []Column
	types   []*Type
	// data are the rows of the current page not yet read, as JSON, and
	// toks the values of the current row.
	data   [][]byte
	toks   [][]byte
	row    []any
	update *int64
	utype  string
	state  string
	err    error
	closed bool
}

func (r *Rows) page(resp *response) {
	r.queryID = resp.ID
	r.nextURI = resp.NextURI
	if resp.Stats.State != "" {
		r.state = resp.Stats.State
	}
	if r.columns == nil && resp.Columns != nil {
		r.columns = resp.Columns
		r.types = make([]*Type, len(resp.Columns))
		for i, col := range resp.Columns {
			t, err := ParseType(col.Type)
			if err != nil {
				// A type this client cannot parse is kept as it came.
				t = &Type{Name: col.Type}
			}
			r.types[i] = t
		}
	}
	if len(resp.Data) > 0 && string(resp.Data) != "null" {
		rows, err := jsontok.SplitArray(resp.Data, r.data[:0])
		if err != nil {
			r.err = fmt.Errorf("trino: decoding a page: %w", err)
			return
		}
		if len(rows) > 0 && r.columns == nil {
			// The query is cancelled when the rows close.
			r.err = errors.New("trino: the coordinator sent rows without columns")
			return
		}
		r.data = rows
	}
	if resp.UpdateType != "" {
		r.utype = resp.UpdateType
	}
	if resp.UpdateCount != nil {
		n := *resp.UpdateCount
		r.update = &n
	}
	if err := queryError(resp); err != nil {
		r.err = err
		r.nextURI = ""
	}
}

// fetch follows nextUri for one more page.
func (r *Rows) fetch() error {
	target, err := r.c.next(r.nextURI)
	if err != nil {
		r.nextURI = ""
		return err
	}
	resp, err := r.c.do(r.ctx, http.MethodGet, target, nil, nil)
	if err != nil {
		return err
	}
	r.page(resp)
	return nil
}

// Next moves to the next row, fetching pages as it needs them. It returns
// false at the end, or on an error, which Err returns.
func (r *Rows) Next() bool {
	if r.closed {
		return false
	}
	for len(r.data) == 0 {
		if r.err != nil || r.nextURI == "" {
			r.Close()
			return false
		}
		if err := r.fetch(); err != nil {
			r.err = err
			r.Close()
			return false
		}
	}
	toks, err := jsontok.SplitArray(r.data[0], r.toks[:0])
	r.toks = toks
	r.data = r.data[1:]
	if err != nil {
		r.err = fmt.Errorf("trino: decoding a row: %w", err)
		r.Close()
		return false
	}
	if len(toks) != len(r.types) {
		r.err = fmt.Errorf("trino: a row has %d values for %d columns", len(toks), len(r.types))
		r.Close()
		return false
	}
	if cap(r.row) < len(toks) {
		r.row = make([]any, len(toks))
	}
	r.row = r.row[:len(toks)]
	for i, tok := range toks {
		value, err := r.types[i].convertJSON(tok)
		if err != nil {
			r.err = fmt.Errorf("trino: column %s: %w", r.columns[i].Name, err)
			r.Close()
			return false
		}
		r.row[i] = value
	}
	return true
}

// Values are the current row's values, converted from their Trino types:
// see Type.Convert. The slice is reused by Next.
func (r *Rows) Values() []any { return r.row }

// Scan copies the current row into dest, one per column; see Assign for
// what each can be.
func (r *Rows) Scan(dest ...any) error {
	if r.row == nil {
		return errors.New("trino: Scan called without a row")
	}
	if len(dest) != len(r.row) {
		return fmt.Errorf("trino: Scan got %d destinations for %d columns", len(dest), len(r.row))
	}
	for i, d := range dest {
		if err := Assign(d, r.row[i]); err != nil {
			return fmt.Errorf("trino: column %s: %w", r.columns[i].Name, err)
		}
	}
	return nil
}

// Columns are the result's columns.
func (r *Rows) Columns() []Column { return r.columns }

// ColumnTypes are the parsed types of the result's columns.
func (r *Rows) ColumnTypes() []*Type { return r.types }

// QueryID is the coordinator's id for the query.
func (r *Rows) QueryID() string { return r.queryID }

// UpdateType is the kind of statement that ran, such as INSERT or CREATE
// TABLE, once the coordinator says.
func (r *Rows) UpdateType() string { return r.utype }

// UpdateCount is the number of rows the statement changed, once the rows
// are read, or -1 when it did not count them.
func (r *Rows) UpdateCount() int64 {
	if r.update == nil {
		return -1
	}
	return *r.update
}

// Err is the error that ended the rows, if any.
func (r *Rows) Err() error { return r.err }

// Close closes the rows, cancelling the query if it has more to send. It
// is safe to call more than once.
func (r *Rows) Close() error {
	if r.closed {
		return r.err
	}
	r.closed = true
	r.data = nil
	if r.nextURI != "" {
		target, err := r.c.next(r.nextURI)
		r.nextURI = ""
		if err == nil {
			r.c.cancel(target)
		}
	}
	return r.err
}

// cancel tells the coordinator to stop a query, which it would otherwise
// stop only once its client goes quiet. It waits at most five seconds,
// whatever the query's context, which may be why it is cancelled.
func (c *Client) cancel(target string) {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, target, nil)
	if err != nil {
		return
	}
	req.Header.Set(c.prefix+"User", c.config.User)
	if c.auth != "" {
		req.Header.Set("Authorization", c.auth)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
	resp.Body.Close()
}
