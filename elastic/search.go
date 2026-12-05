// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package elastic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// SearchResult is a search's answer.
type SearchResult struct {
	Took     int64 `json:"took"`
	TimedOut bool  `json:"timed_out"`
	Hits     struct {
		Total    Total    `json:"total"`
		MaxScore *float64 `json:"max_score"`
		Hits     []Hit    `json:"hits"`
	} `json:"hits"`
	// Aggregations are the results of the search's aggregations, by name,
	// each as the cluster sent it.
	Aggregations map[string]json.RawMessage `json:"aggregations"`
	ScrollID     string                     `json:"_scroll_id"`
	PitID        string                     `json:"pit_id"`
}

// Total is how many documents matched: Value exactly, if Relation is eq,
// or at least Value, if gte.
type Total struct {
	Value    int64  `json:"value"`
	Relation string `json:"relation"`
}

// UnmarshalJSON reads the object of Elasticsearch 7 and later and
// OpenSearch, or the bare number of older clusters and rest_total_hits_as_int.
func (t *Total) UnmarshalJSON(data []byte) error {
	var n int64
	if json.Unmarshal(data, &n) == nil {
		*t = Total{Value: n, Relation: "eq"}
		return nil
	}
	type plain Total
	return json.Unmarshal(data, (*plain)(t))
}

// Hit is one matching document.
type Hit struct {
	Index  string          `json:"_index"`
	ID     string          `json:"_id"`
	Score  *float64        `json:"_score"`
	Source json.RawMessage `json:"_source"`
	Sort   []any           `json:"sort"`
	// Fields are the stored and docvalue fields asked for.
	Fields    map[string]json.RawMessage `json:"fields"`
	Highlight map[string][]string        `json:"highlight"`
}

// Decode decodes the hit's source into dest, as encoding/json would.
func (h *Hit) Decode(dest any) error {
	if len(h.Source) == 0 {
		return errors.New("elastic: the hit has no _source")
	}
	return json.Unmarshal(h.Source, dest)
}

// Search runs a search over index (several separated by commas, or empty
// for all) with body, the query DSL: a map, a struct, or JSON as []byte or
// a string.
func (c *Client) Search(ctx context.Context, index string, body any) (*SearchResult, error) {
	out := &SearchResult{}
	path := "/_search"
	if index != "" {
		path = escape(index) + path
	}
	if err := c.Do(ctx, http.MethodPost, path, nil, body, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Count counts the documents in index that query matches; nil matches all.
func (c *Client) Count(ctx context.Context, index string, query any) (int64, error) {
	var body any
	if query != nil {
		body = map[string]any{"query": query}
	}
	var out struct {
		Count int64 `json:"count"`
	}
	path := "/_count"
	if index != "" {
		path = escape(index) + path
	}
	return out.Count, c.Do(ctx, http.MethodPost, path, nil, body, &out)
}

// KNN finds the k documents in index whose vector field is nearest vector,
// as an approximate nearest-neighbour search: Elasticsearch's knn search on
// a dense_vector field, OpenSearch's knn query on a knn_vector field.
// filter, if not nil, is a query the documents must also match.
// numCandidates, used by Elasticsearch, is how many to consider per shard;
// zero means ten times k.
func (c *Client) KNN(ctx context.Context, index, field string, vector []float32, k, numCandidates int, filter any) (*SearchResult, error) {
	info, err := c.distribution(ctx)
	if err != nil {
		return nil, err
	}
	if numCandidates <= 0 {
		numCandidates = max(10*k, 100)
	}
	var body map[string]any
	if info.OpenSearch() {
		knn := map[string]any{"vector": vector, "k": k}
		if filter != nil {
			knn["filter"] = filter
		}
		body = map[string]any{"size": k, "query": map[string]any{"knn": map[string]any{field: knn}}}
	} else {
		knn := map[string]any{"field": field, "query_vector": vector, "k": k, "num_candidates": numCandidates}
		if filter != nil {
			knn["filter"] = filter
		}
		body = map[string]any{"size": k, "knn": knn}
	}
	return c.Search(ctx, index, body)
}

// Scroll reads every document a search matches, a page at a time, through
// the scroll API, which Elasticsearch and OpenSearch both have.
type Scroll struct {
	c         *Client
	keepAlive string
	id        string
	page      []Hit
	pos       int
	total     Total
	started   bool
	done      bool
	err       error
	index     string
	body      any
}

// NewScroll prepares a scroll over index with body, the query DSL, its size
// the page size. keepAlive is how long the cluster keeps the scroll between
// pages; zero means a minute.
func (c *Client) NewScroll(index string, body any, keepAlive time.Duration) *Scroll {
	if keepAlive <= 0 {
		keepAlive = time.Minute
	}
	return &Scroll{c: c, index: index, body: body, keepAlive: fmt.Sprintf("%ds", int(keepAlive.Seconds()+0.5))}
}

// Next advances to the next hit, fetching the next page when the current
// one runs out. It reports false at the end or on an error, which Err
// returns; at the end, the scroll is cleared on the cluster.
func (s *Scroll) Next(ctx context.Context) bool {
	if s.done {
		return false
	}
	if s.pos < len(s.page) {
		s.pos++
		return true
	}
	var res SearchResult
	var err error
	if !s.started {
		s.started = true
		path := "/_search"
		if s.index != "" {
			path = escape(s.index) + path
		}
		err = s.c.Do(ctx, http.MethodPost, path, url.Values{"scroll": {s.keepAlive}}, s.body, &res)
		s.total = res.Hits.Total
	} else if s.id != "" {
		err = s.c.Do(ctx, http.MethodPost, "/_search/scroll", nil, map[string]any{"scroll": s.keepAlive, "scroll_id": s.id}, &res)
	}
	if res.ScrollID != "" {
		s.id = res.ScrollID
	}
	if err != nil || len(res.Hits.Hits) == 0 {
		s.err = err
		_ = s.Close(ctx)
		return false
	}
	s.page, s.pos = res.Hits.Hits, 1
	return true
}

// Hit is the current hit.
func (s *Scroll) Hit() *Hit {
	if s.pos == 0 || s.pos > len(s.page) {
		return nil
	}
	return &s.page[s.pos-1]
}

// Total is how many documents the search matched, once Next has fetched
// the first page.
func (s *Scroll) Total() Total { return s.total }

// Err is the error that ended the scroll.
func (s *Scroll) Err() error { return s.err }

// Close clears the scroll on the cluster, freeing what it held, if it is
// not over already.
func (s *Scroll) Close(ctx context.Context) error {
	s.done = true
	s.page = nil
	if s.id == "" {
		return nil
	}
	id := s.id
	s.id = ""
	err := s.c.Do(ctx, http.MethodDelete, "/_search/scroll", nil, map[string]any{"scroll_id": []string{id}}, nil)
	if IsNotFound(err) {
		return nil
	}
	return err
}
