// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package elastic

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// Bulk gathers writes to send as one _bulk request. It is not safe for
// concurrent use. Its buffer is kept across Do, so a Bulk reused for batch
// after batch allocates for it only as the batches grow.
type Bulk struct {
	c   *Client
	buf bytes.Buffer
	n   int
	err error
}

// Bulk starts a bulk request.
func (c *Client) Bulk() *Bulk { return &Bulk{c: c} }

// Len is how many writes have been added since the last Do.
func (b *Bulk) Len() int { return b.n }

// Size is how many bytes they take, for flushing at a size.
func (b *Bulk) Size() int { return b.buf.Len() }

type bulkMeta struct {
	Index string `json:"_index,omitempty"`
	ID    string `json:"_id,omitempty"`
}

func (b *Bulk) add(action string, meta bulkMeta, doc any) *Bulk {
	if b.err != nil {
		return b
	}
	start := b.buf.Len()
	b.buf.WriteString(`{"`)
	b.buf.WriteString(action)
	b.buf.WriteString(`":`)
	m, _ := json.Marshal(meta)
	b.buf.Write(m)
	b.buf.WriteString("}\n")
	if doc != nil {
		raw, err := encodeBody(doc)
		if err == nil && bytes.ContainsAny(raw, "\n\r") {
			// A document must take one line; re-encode it compactly.
			var compact bytes.Buffer
			if err = json.Compact(&compact, raw); err == nil {
				raw = compact.Bytes()
			}
		}
		if err != nil {
			b.buf.Truncate(start)
			b.err = fmt.Errorf("elastic: bulk %s of %q: %w", action, meta.ID, err)
			return b
		}
		b.buf.Write(raw)
		b.buf.WriteByte('\n')
	}
	b.n++
	return b
}

// Index adds a write of doc as the document id in index, replacing one
// that is there; an empty id has the cluster make one up.
func (b *Bulk) Index(index, id string, doc any) *Bulk {
	return b.add("index", bulkMeta{Index: index, ID: id}, doc)
}

// Create adds a write of doc as the document id, failing that item if one
// is there.
func (b *Bulk) Create(index, id string, doc any) *Bulk {
	return b.add("create", bulkMeta{Index: index, ID: id}, doc)
}

// Update adds a merge of partial into the document id.
func (b *Bulk) Update(index, id string, partial any) *Bulk {
	return b.add("update", bulkMeta{Index: index, ID: id}, map[string]any{"doc": partial})
}

// Delete adds a delete of the document id.
func (b *Bulk) Delete(index, id string) *Bulk {
	return b.add("delete", bulkMeta{Index: index, ID: id}, nil)
}

// BulkResult is what the cluster says of a bulk request.
type BulkResult struct {
	Took   int64      `json:"took"`
	Errors bool       `json:"errors"`
	Items  []BulkItem `json:"-"`
}

// BulkItem is one write's outcome, in the order they were added.
type BulkItem struct {
	Action  string
	Index   string
	ID      string
	Status  int
	Result  string
	Version int64
	// Error is set for a write that failed; the others went through.
	Error *Error
}

// Failed returns the items that failed.
func (r *BulkResult) Failed() []BulkItem {
	var out []BulkItem
	for _, item := range r.Items {
		if item.Error != nil {
			out = append(out, item)
		}
	}
	return out
}

// Do sends the writes and resets the Bulk for the next batch. A write that
// failed does not fail the request: see BulkResult.Errors and Failed. A
// bulk request is a POST, so a node that took it and then failed to answer
// is not sent it again; the writes may or may not have happened.
func (b *Bulk) Do(ctx context.Context, refresh Refresh) (*BulkResult, error) {
	if b.err != nil {
		err := b.err
		b.reset()
		return nil, err
	}
	if b.n == 0 {
		return &BulkResult{}, nil
	}
	var raw struct {
		Took   int64                                   `json:"took"`
		Errors bool                                    `json:"errors"`
		Items  []map[string]map[string]json.RawMessage `json:"items"`
	}
	err := b.c.do(ctx, http.MethodPost, "/_bulk", refreshQuery(refresh), b.buf.Bytes(), "application/x-ndjson", &raw)
	b.reset()
	if err != nil {
		return nil, err
	}
	out := &BulkResult{Took: raw.Took, Errors: raw.Errors, Items: make([]BulkItem, 0, len(raw.Items))}
	for _, entry := range raw.Items {
		for action, fields := range entry {
			item := BulkItem{Action: action}
			var detail struct {
				Index   string          `json:"_index"`
				ID      string          `json:"_id"`
				Status  int             `json:"status"`
				Result  string          `json:"result"`
				Version int64           `json:"_version"`
				Error   json.RawMessage `json:"error"`
			}
			whole, _ := json.Marshal(fields)
			if err := json.Unmarshal(whole, &detail); err != nil {
				return nil, fmt.Errorf("elastic: decoding a bulk item: %w", err)
			}
			item.Index, item.ID, item.Status, item.Result, item.Version = detail.Index, detail.ID, detail.Status, detail.Result, detail.Version
			if len(detail.Error) > 0 && string(detail.Error) != "null" {
				e := parseError(detail.Status, append([]byte(`{"error":`), append(detail.Error, '}')...))
				e.Body = detail.Error
				item.Error = e
			}
			out.Items = append(out.Items, item)
		}
	}
	return out, nil
}

func (b *Bulk) reset() {
	b.buf.Reset()
	b.n = 0
	b.err = nil
}
