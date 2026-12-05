// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package elastic

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// SQLColumn is a column of a SQL result.
type SQLColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// SQLRows is the result of a SQL query, read a page at a time: Elasticsearch
// SQL (_sql) or the OpenSearch SQL plugin (_plugins/_sql), whichever the
// cluster is.
type SQLRows struct {
	c       *Client
	open    bool
	cursor  string
	columns []SQLColumn
	page    [][]any
	pos     int
	err     error
	done    bool
}

// SQL runs a query. fetchSize is how many rows to read at a time; zero
// leaves it to the cluster. Parameters are not interpolated: params, if
// any, are sent to Elasticsearch, which binds them to the ? in the query;
// OpenSearch has no parameters, and a query with params is refused there.
func (c *Client) SQL(ctx context.Context, query string, fetchSize int, params ...any) (*SQLRows, error) {
	info, err := c.distribution(ctx)
	if err != nil {
		return nil, err
	}
	r := &SQLRows{c: c, open: info.OpenSearch()}
	body := map[string]any{"query": query}
	if fetchSize > 0 {
		body["fetch_size"] = fetchSize
	}
	if len(params) > 0 {
		if r.open {
			return nil, fmt.Errorf("elastic: OpenSearch SQL takes no parameters")
		}
		body["params"] = params
	}
	if err := r.fetch(ctx, body); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *SQLRows) path() string {
	if r.open {
		return "/_plugins/_sql?format=jdbc"
	}
	return "/_sql?format=json"
}

func (r *SQLRows) fetch(ctx context.Context, body map[string]any) error {
	var raw struct {
		// Elasticsearch
		Columns []SQLColumn `json:"columns"`
		Rows    [][]any     `json:"rows"`
		// OpenSearch
		Schema   []SQLColumn `json:"schema"`
		Datarows [][]any     `json:"datarows"`
		Cursor   string      `json:"cursor"`
		Status   int         `json:"status"`
	}
	if err := r.c.Do(ctx, http.MethodPost, r.path(), nil, body, &raw); err != nil {
		return err
	}
	if raw.Columns != nil {
		r.columns = raw.Columns
	}
	if raw.Schema != nil {
		r.columns = raw.Schema
	}
	r.page, r.pos = raw.Rows, 0
	if r.open {
		r.page = raw.Datarows
	}
	r.cursor = raw.Cursor
	return nil
}

// Columns are the result's columns.
func (r *SQLRows) Columns() []SQLColumn { return r.columns }

// Next advances to the next row, fetching the next page by the cursor when
// the current one runs out.
func (r *SQLRows) Next(ctx context.Context) bool {
	if r.done {
		return false
	}
	for r.pos >= len(r.page) {
		if r.cursor == "" {
			r.done = true
			return false
		}
		if err := r.fetch(ctx, map[string]any{"cursor": r.cursor}); err != nil {
			r.err = err
			r.done = true
			return false
		}
	}
	r.pos++
	return true
}

// Values is the current row, a value per column, as JSON decodes them:
// numbers as float64, unless Scan is asked for another type.
func (r *SQLRows) Values() []any {
	if r.pos == 0 || r.pos > len(r.page) {
		return nil
	}
	return r.page[r.pos-1]
}

// Scan copies the current row into dest, one per column, converting as
// encoding/json converts the value's JSON into the destination's type.
func (r *SQLRows) Scan(dest ...any) error {
	row := r.Values()
	if row == nil {
		return fmt.Errorf("elastic: Scan called without a row; call Next first")
	}
	if len(dest) != len(row) {
		return fmt.Errorf("elastic: Scan given %d destinations for %d columns", len(dest), len(row))
	}
	for i, d := range dest {
		if d == nil {
			continue
		}
		raw, err := json.Marshal(row[i])
		if err == nil {
			err = json.Unmarshal(raw, d)
		}
		if err != nil {
			return fmt.Errorf("elastic: column %q: %w", r.columns[i].Name, err)
		}
	}
	return nil
}

// Err is the error that ended the rows.
func (r *SQLRows) Err() error { return r.err }

// Close frees the cursor on the cluster, if the rows were not read to the
// end.
func (r *SQLRows) Close(ctx context.Context) error {
	r.done = true
	if r.cursor == "" {
		return nil
	}
	cursor := r.cursor
	r.cursor = ""
	path := "/_sql/close"
	if r.open {
		path = "/_plugins/_sql/close"
	}
	return r.c.Do(ctx, http.MethodPost, path, nil, map[string]any{"cursor": cursor}, nil)
}
