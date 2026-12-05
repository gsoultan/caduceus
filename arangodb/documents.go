// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package arangodb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// Meta is a document's identity after a write: its key, its id
// (collection/key) and its revision.
type Meta struct {
	Key string `json:"_key"`
	ID  string `json:"_id"`
	Rev string `json:"_rev"`
}

// checkName refuses a collection name or key that is empty or holds a
// slash, which would change the request's path.
func checkName(what, s string) error {
	if s == "" || strings.ContainsAny(s, "/") {
		return fmt.Errorf("arangodb: invalid %s %q", what, s)
	}
	return nil
}

func (c *Client) documentPath(collection, key string) (string, error) {
	if err := checkName("collection name", collection); err != nil {
		return "", err
	}
	if key == "" {
		return c.path("_api", "document", url.PathEscape(collection)), nil
	}
	if err := checkName("document key", key); err != nil {
		return "", err
	}
	return c.path("_api", "document", url.PathEscape(collection), url.PathEscape(key)), nil
}

// WriteOptions tunes a document write.
type WriteOptions struct {
	// IfMatch, if set, makes the write fail with a precondition error
	// unless the document's revision is this one.
	IfMatch string
	// WaitForSync waits for the write to reach disk.
	WaitForSync bool
	// ReturnNew decodes the document as written into the given value.
	ReturnNew any
}

func (o *WriteOptions) apply() (url.Values, http.Header) {
	q := url.Values{}
	var h http.Header
	if o == nil {
		return q, h
	}
	if o.WaitForSync {
		q.Set("waitForSync", "true")
	}
	if o.ReturnNew != nil {
		q.Set("returnNew", "true")
	}
	if o.IfMatch != "" {
		h = http.Header{"If-Match": {o.IfMatch}}
		q.Set("ignoreRevs", "false")
	}
	return q, h
}

type writeResult struct {
	Meta
	New json.RawMessage `json:"new"`
}

func (c *Client) write(ctx context.Context, method, collection, key string, doc any, opts *WriteOptions) (Meta, error) {
	p, err := c.documentPath(collection, key)
	if err != nil {
		return Meta{}, err
	}
	q, h := opts.apply()
	var r writeResult
	if _, err := c.do(ctx, method, p, q, doc, h, &r); err != nil {
		return Meta{}, err
	}
	if opts != nil && opts.ReturnNew != nil && len(r.New) > 0 {
		dec := json.NewDecoder(bytes.NewReader(r.New))
		dec.UseNumber()
		if err := dec.Decode(opts.ReturnNew); err != nil {
			return r.Meta, fmt.Errorf("arangodb: %w", err)
		}
	}
	return r.Meta, nil
}

// CreateDocument inserts a document, which may set its own _key, into a
// collection.
func (c *Client) CreateDocument(ctx context.Context, collection string, doc any, opts *WriteOptions) (Meta, error) {
	return c.write(ctx, http.MethodPost, collection, "", doc, opts)
}

// ReplaceDocument replaces a document whole.
func (c *Client) ReplaceDocument(ctx context.Context, collection, key string, doc any, opts *WriteOptions) (Meta, error) {
	return c.write(ctx, http.MethodPut, collection, key, doc, opts)
}

// UpdateDocument merges patch into a document.
func (c *Client) UpdateDocument(ctx context.Context, collection, key string, patch any, opts *WriteOptions) (Meta, error) {
	return c.write(ctx, http.MethodPatch, collection, key, patch, opts)
}

// RemoveDocument deletes a document.
func (c *Client) RemoveDocument(ctx context.Context, collection, key string, opts *WriteOptions) (Meta, error) {
	return c.write(ctx, http.MethodDelete, collection, key, nil, opts)
}

// ReadDocument decodes a document into dest and returns its revision. A
// document that does not exist is an error IsNotFound recognizes.
func (c *Client) ReadDocument(ctx context.Context, collection, key string, dest any) (string, error) {
	if err := checkName("document key", key); err != nil {
		return "", err
	}
	p, err := c.documentPath(collection, key)
	if err != nil {
		return "", err
	}
	h, err := c.do(ctx, http.MethodGet, p, nil, nil, nil, dest)
	if err != nil {
		return "", err
	}
	return strings.Trim(h.Get("Etag"), `"`), nil
}

// CollectionOptions tunes a new collection.
type CollectionOptions struct {
	// Edge makes an edge collection, whose documents have _from and _to.
	Edge bool
	// WaitForSync makes every write wait for the disk.
	WaitForSync bool
}

// CreateCollection creates a collection.
func (c *Client) CreateCollection(ctx context.Context, name string, opts *CollectionOptions) error {
	if err := checkName("collection name", name); err != nil {
		return err
	}
	body := map[string]any{"name": name, "type": 2}
	if opts != nil {
		if opts.Edge {
			body["type"] = 3
		}
		if opts.WaitForSync {
			body["waitForSync"] = true
		}
	}
	_, err := c.do(ctx, http.MethodPost, c.path("_api", "collection"), nil, body, nil, nil)
	return err
}

// DropCollection drops a collection.
func (c *Client) DropCollection(ctx context.Context, name string) error {
	if err := checkName("collection name", name); err != nil {
		return err
	}
	_, err := c.do(ctx, http.MethodDelete, c.path("_api", "collection", url.PathEscape(name)), nil, nil, nil, nil)
	return err
}

// CollectionInfo describes a collection.
type CollectionInfo struct {
	Name     string `json:"name"`
	ID       string `json:"id"`
	Type     int    `json:"type"`
	IsSystem bool   `json:"isSystem"`
}

// Edge reports whether the collection is an edge collection.
func (i CollectionInfo) Edge() bool { return i.Type == 3 }

// Collections lists the database's collections, leaving out system
// collections.
func (c *Client) Collections(ctx context.Context) ([]CollectionInfo, error) {
	var r struct {
		Result []CollectionInfo `json:"result"`
	}
	q := url.Values{"excludeSystem": {"true"}}
	_, err := c.do(ctx, http.MethodGet, c.path("_api", "collection"), q, nil, nil, &r)
	return r.Result, err
}

// CreateDatabase creates a database, which Use can then reach.
func (c *Client) CreateDatabase(ctx context.Context, name string) error {
	if err := checkName("database name", name); err != nil {
		return err
	}
	_, err := c.Use("_system").do(ctx, http.MethodPost, c.Use("_system").path("_api", "database"), nil, map[string]any{"name": name}, nil, nil)
	return err
}

// DropDatabase drops a database.
func (c *Client) DropDatabase(ctx context.Context, name string) error {
	if err := checkName("database name", name); err != nil {
		return err
	}
	s := c.Use("_system")
	_, err := s.do(ctx, http.MethodDelete, s.path("_api", "database", url.PathEscape(name)), nil, nil, nil, nil)
	return err
}

// Databases lists the databases the user can reach.
func (c *Client) Databases(ctx context.Context) ([]string, error) {
	var r struct {
		Result []string `json:"result"`
	}
	s := c.Use("_system")
	_, err := s.do(ctx, http.MethodGet, s.path("_api", "database", "user"), nil, nil, nil, &r)
	return r.Result, err
}

// EdgeDefinition is a named graph's edge collection and the vertex
// collections its edges join.
type EdgeDefinition struct {
	Collection string   `json:"collection"`
	From       []string `json:"from"`
	To         []string `json:"to"`
}

// CreateGraph creates a named graph, creating its collections if they do
// not exist.
func (c *Client) CreateGraph(ctx context.Context, name string, edges []EdgeDefinition, orphans ...string) error {
	if err := checkName("graph name", name); err != nil {
		return err
	}
	body := map[string]any{"name": name, "edgeDefinitions": edges}
	if len(orphans) > 0 {
		body["orphanCollections"] = orphans
	}
	_, err := c.do(ctx, http.MethodPost, c.path("_api", "gharial"), nil, body, nil, nil)
	return err
}

// DropGraph drops a named graph, and its collections too if
// dropCollections is set.
func (c *Client) DropGraph(ctx context.Context, name string, dropCollections bool) error {
	if err := checkName("graph name", name); err != nil {
		return err
	}
	var q url.Values
	if dropCollections {
		q = url.Values{"dropCollections": {"true"}}
	}
	_, err := c.do(ctx, http.MethodDelete, c.path("_api", "gharial", url.PathEscape(name)), q, nil, nil, nil)
	return err
}
