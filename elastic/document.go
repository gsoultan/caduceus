// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package elastic

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
)

// Refresh is when a write becomes visible to search.
type Refresh string

const (
	// RefreshDefault leaves it to the index's refresh interval.
	RefreshDefault Refresh = ""
	// RefreshNow refreshes the shards the write touched at once.
	RefreshNow Refresh = "true"
	// RefreshWaitFor waits for the next refresh before answering.
	RefreshWaitFor Refresh = "wait_for"
)

func refreshQuery(r Refresh) url.Values {
	if r == RefreshDefault {
		return nil
	}
	return url.Values{"refresh": {string(r)}}
}

// escape joins path segments, each escaped. A segment of dots alone, which
// url.PathEscape leaves as it is, is escaped too: a document ID of "..",
// resolved as a dot segment by a proxy on the way, would turn
// DELETE /index/_doc/.. into DELETE /index, and delete the index.
func escape(segments ...string) string {
	var b strings.Builder
	for _, s := range segments {
		b.WriteByte('/')
		if s == "." || s == ".." {
			b.WriteString(strings.Repeat("%2E", len(s)))
			continue
		}
		b.WriteString(url.PathEscape(s))
	}
	return b.String()
}

// WriteResult is what the cluster says of a document written or deleted.
type WriteResult struct {
	Index       string `json:"_index"`
	ID          string `json:"_id"`
	Version     int64  `json:"_version"`
	Result      string `json:"result"` // created, updated, deleted, noop
	SeqNo       int64  `json:"_seq_no"`
	PrimaryTerm int64  `json:"_primary_term"`
}

// Index writes doc, encoded as JSON unless it is already []byte,
// json.RawMessage or a string, as the document id in index, replacing one
// that is there. An empty id has the cluster make one up, and the write is
// then not retried on another node.
func (c *Client) Index(ctx context.Context, index, id string, doc any, refresh Refresh) (WriteResult, error) {
	var out WriteResult
	if id == "" {
		return out, c.Do(ctx, http.MethodPost, escape(index, "_doc"), refreshQuery(refresh), doc, &out)
	}
	return out, c.Do(ctx, http.MethodPut, escape(index, "_doc", id), refreshQuery(refresh), doc, &out)
}

// Create writes doc as the document id in index only if there is none:
// one that is there is a 409, IsConflict.
func (c *Client) Create(ctx context.Context, index, id string, doc any, refresh Refresh) (WriteResult, error) {
	var out WriteResult
	return out, c.Do(ctx, http.MethodPut, escape(index, "_create", id), refreshQuery(refresh), doc, &out)
}

// Get reads the document id from index into dest, as encoding/json would,
// and reports whether it was there.
func (c *Client) Get(ctx context.Context, index, id string, dest any) (bool, error) {
	var out struct {
		Found  bool            `json:"found"`
		Source json.RawMessage `json:"_source"`
	}
	err := c.Do(ctx, http.MethodGet, escape(index, "_doc", id), nil, nil, &out)
	if IsNotFound(err) {
		var e *Error
		// A missing index is an error; a missing document is not.
		if asError(err, &e) && e.Type == "index_not_found_exception" {
			return false, err
		}
		return false, nil
	}
	if err != nil || !out.Found {
		return false, err
	}
	if dest != nil {
		if err := json.Unmarshal(out.Source, dest); err != nil {
			return true, err
		}
	}
	return true, nil
}

// Update merges partial into the document id, as an update's doc. With
// upsert, a missing document is created from partial.
func (c *Client) Update(ctx context.Context, index, id string, partial any, upsert bool, refresh Refresh) (WriteResult, error) {
	var out WriteResult
	body := map[string]any{"doc": partial}
	if upsert {
		body["doc_as_upsert"] = true
	}
	return out, c.Do(ctx, http.MethodPost, escape(index, "_update", id), refreshQuery(refresh), body, &out)
}

// Delete deletes the document id; a missing one is a 404, IsNotFound.
func (c *Client) Delete(ctx context.Context, index, id string, refresh Refresh) (WriteResult, error) {
	var out WriteResult
	return out, c.Do(ctx, http.MethodDelete, escape(index, "_doc", id), refreshQuery(refresh), nil, &out)
}

// CreateIndex creates an index; body, if not nil, has its settings and
// mappings.
func (c *Client) CreateIndex(ctx context.Context, index string, body any) error {
	return c.Do(ctx, http.MethodPut, escape(index), nil, body, nil)
}

// DeleteIndex deletes indices; a missing one is a 404.
func (c *Client) DeleteIndex(ctx context.Context, indices ...string) error {
	return c.Do(ctx, http.MethodDelete, escape(strings.Join(indices, ",")), nil, nil, nil)
}

// IndexExists reports whether an index, or an alias, exists.
func (c *Client) IndexExists(ctx context.Context, index string) (bool, error) {
	err := c.Do(ctx, http.MethodHead, escape(index), nil, nil, nil)
	if IsNotFound(err) {
		return false, nil
	}
	return err == nil, err
}

// Refresh makes every write to indices so far visible to search; none
// means all.
func (c *Client) Refresh(ctx context.Context, indices ...string) error {
	path := "/_refresh"
	if len(indices) > 0 {
		path = escape(strings.Join(indices, ",")) + path
	}
	return c.Do(ctx, http.MethodPost, path, nil, nil, nil)
}
