// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package arangodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// QueryOptions tunes a query.
type QueryOptions struct {
	// BatchSize is how many results a batch holds; zero leaves the
	// client's or the server's.
	BatchSize int
	// Count asks for the number of results, which Cursor.Count returns.
	Count bool
	// FullCount asks for the number of results before the last LIMIT,
	// which Cursor.Stats has.
	FullCount bool
	// Stream runs the query as a streaming cursor: results are computed
	// as they are fetched, not all up front.
	Stream bool
	// MaxRuntime, if positive, makes the server stop the query after it.
	MaxRuntime time.Duration
	// MemoryLimit, if positive, bounds the query's memory on the server,
	// in bytes.
	MemoryLimit int64
	// TTL, if positive, is how long the server keeps the cursor between
	// batches.
	TTL time.Duration
}

type cursorResponse struct {
	ID      string            `json:"id"`
	Result  []json.RawMessage `json:"result"`
	HasMore bool              `json:"hasMore"`
	Count   *int64            `json:"count"`
	Extra   json.RawMessage   `json:"extra"`
}

// Cursor is a query's results, fetched a batch at a time as Next needs
// them. Close it, or read it to the end, to free it on the server.
type Cursor struct {
	c     *Client
	ctx   context.Context
	id    string
	batch []json.RawMessage
	i     int
	more  bool
	count *int64
	extra json.RawMessage
	err   error
	done  bool
}

// Query runs an AQL query with bind parameters, such as @name for a
// value and @@coll for a collection's name, and returns a cursor over its
// results.
func (c *Client) Query(ctx context.Context, query string, bindVars map[string]any) (*Cursor, error) {
	return c.QueryWith(ctx, query, bindVars, nil)
}

// QueryWith runs a query with options; see Query.
func (c *Client) QueryWith(ctx context.Context, query string, bindVars map[string]any, opts *QueryOptions) (*Cursor, error) {
	body := map[string]any{"query": query}
	if len(bindVars) > 0 {
		body["bindVars"] = bindVars
	}
	batch := c.config.BatchSize
	options := map[string]any{}
	if opts != nil {
		if opts.BatchSize > 0 {
			batch = opts.BatchSize
		}
		if opts.Count {
			body["count"] = true
		}
		if opts.TTL > 0 {
			body["ttl"] = seconds(opts.TTL)
		}
		if opts.MemoryLimit > 0 {
			body["memoryLimit"] = opts.MemoryLimit
		}
		if opts.FullCount {
			options["fullCount"] = true
		}
		if opts.Stream {
			options["stream"] = true
		}
		if opts.MaxRuntime > 0 {
			options["maxRuntime"] = seconds(opts.MaxRuntime)
		}
	}
	if batch > 0 {
		body["batchSize"] = batch
	}
	if len(options) > 0 {
		body["options"] = options
	}
	var r cursorResponse
	if _, err := c.do(ctx, http.MethodPost, c.path("_api", "cursor"), nil, body, nil, &r); err != nil {
		return nil, err
	}
	cur := &Cursor{c: c, ctx: ctx, i: -1}
	cur.take(&r)
	return cur, nil
}

func (cur *Cursor) take(r *cursorResponse) {
	cur.batch, cur.i, cur.more = r.Result, -1, r.HasMore
	if r.ID != "" {
		cur.id = r.ID
	}
	if r.Count != nil {
		cur.count = r.Count
	}
	if len(r.Extra) > 0 {
		cur.extra = r.Extra
	}
	if !r.HasMore {
		// The server frees a cursor whose results are all sent.
		cur.id = ""
	}
}

// Next moves to the next result, fetching a batch if it needs one, and
// reports whether there is one. When it returns false, check Err.
func (cur *Cursor) Next() bool {
	if cur.err != nil || cur.done {
		return false
	}
	for {
		cur.i++
		if cur.i < len(cur.batch) {
			return true
		}
		if !cur.more {
			cur.done = true
			cur.batch = nil
			return false
		}
		if cur.id == "" {
			cur.err = errors.New("arangodb: the server said there are more results, but gave no cursor")
			return false
		}
		var r cursorResponse
		if _, err := cur.c.do(cur.ctx, http.MethodPost, cur.c.path("_api", "cursor", url.PathEscape(cur.id)), nil, nil, nil, &r); err != nil {
			cur.err = err
			cur.Close()
			return false
		}
		cur.take(&r)
	}
}

// Value is the current result's JSON. It is valid until the next batch
// is fetched.
func (cur *Cursor) Value() json.RawMessage {
	if cur.i < 0 || cur.i >= len(cur.batch) {
		return nil
	}
	return cur.batch[cur.i]
}

// Scan decodes the current result into dest, as json.Unmarshal does, with
// numbers decoded as json.Number into an interface.
func (cur *Cursor) Scan(dest any) error {
	v := cur.Value()
	if v == nil {
		return errors.New("arangodb: Scan without a result")
	}
	dec := json.NewDecoder(bytes.NewReader(v))
	dec.UseNumber()
	if err := dec.Decode(dest); err != nil {
		return fmt.Errorf("arangodb: %w", err)
	}
	return nil
}

// Err is the error that ended Next, if any.
func (cur *Cursor) Err() error { return cur.err }

// Count is the number of results, if the query asked for it.
func (cur *Cursor) Count() (int64, bool) {
	if cur.count == nil {
		return 0, false
	}
	return *cur.count, true
}

// Stats is the query's statistics and warnings, as the server's extra
// attribute has them, once the last batch is fetched.
func (cur *Cursor) Stats() json.RawMessage { return cur.extra }

// Close frees the cursor on the server if it has results left. It uses
// the query's context, but carries on for a few seconds after it is done.
func (cur *Cursor) Close() error {
	cur.done = true
	cur.batch = nil
	if cur.id == "" {
		return nil
	}
	id := cur.id
	cur.id = ""
	ctx, cancel := context.WithTimeout(context.WithoutCancel(cur.ctx), 5*time.Second)
	defer cancel()
	_, err := cur.c.do(ctx, http.MethodDelete, cur.c.path("_api", "cursor", url.PathEscape(id)), nil, nil, nil, nil)
	if IsNotFound(err) {
		return nil
	}
	return err
}

// Exec runs a query whose results are not wanted, such as an INSERT
// without RETURN.
func (c *Client) Exec(ctx context.Context, query string, bindVars map[string]any) error {
	cur, err := c.Query(ctx, query, bindVars)
	if err != nil {
		return err
	}
	return cur.Close()
}

// All runs a query and decodes every result into a slice.
func All[T any](ctx context.Context, c *Client, query string, bindVars map[string]any) ([]T, error) {
	cur, err := c.Query(ctx, query, bindVars)
	if err != nil {
		return nil, err
	}
	defer cur.Close()
	var out []T
	for cur.Next() {
		var v T
		if err := cur.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, cur.Err()
}
