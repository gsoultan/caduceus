// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package weaviate

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// Object is a stored object: its class, id, properties and vectors.
type Object struct {
	Class string `json:"class"`
	// ID is a UUID; empty has Weaviate make one.
	ID         string         `json:"id,omitempty"`
	Properties map[string]any `json:"properties,omitempty"`
	// Vector is the object's vector, if the class has one unnamed; Vectors
	// are its named vectors.
	Vector  []float32            `json:"vector,omitempty"`
	Vectors map[string][]float32 `json:"vectors,omitempty"`
	Tenant  string               `json:"tenant,omitempty"`

	CreationTimeUnix   int64 `json:"creationTimeUnix,omitempty"`
	LastUpdateTimeUnix int64 `json:"lastUpdateTimeUnix,omitempty"`

	// Additional are what a search adds, such as distance, score and
	// explainScore.
	Additional map[string]any `json:"additional,omitempty"`
}

func (c *Client) objectPath(class, id string) (string, error) {
	if err := name("class", class); err != nil {
		return "", err
	}
	if err := uuid(id); err != nil {
		return "", err
	}
	return "/v1/objects/" + class + "/" + id, nil
}

// Create stores a new object and returns it as stored, with its id.
func (c *Client) Create(ctx context.Context, obj Object) (*Object, error) {
	if err := name("class", obj.Class); err != nil {
		return nil, err
	}
	if obj.ID != "" {
		if err := uuid(obj.ID); err != nil {
			return nil, err
		}
	}
	out := &Object{}
	if err := c.do(ctx, http.MethodPost, "/v1/objects", nil, obj, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Get returns an object, with its vectors if withVector is true.
func (c *Client) Get(ctx context.Context, class, id, tenant string, withVector bool) (*Object, error) {
	path, err := c.objectPath(class, id)
	if err != nil {
		return nil, err
	}
	q := tenantQuery(tenant)
	if withVector {
		if q == nil {
			q = url.Values{}
		}
		q.Set("include", "vector")
	}
	out := &Object{}
	if err := c.do(ctx, http.MethodGet, path, q, nil, out); err != nil {
		return nil, err
	}
	return out, nil
}

// Exists reports whether an object exists.
func (c *Client) Exists(ctx context.Context, class, id, tenant string) (bool, error) {
	path, err := c.objectPath(class, id)
	if err != nil {
		return false, err
	}
	_, err = c.request(ctx, http.MethodHead, path, tenantQuery(tenant), nil, nil)
	if IsNotFound(err) {
		return false, nil
	}
	return err == nil, err
}

// Replace replaces an object's properties and vectors.
func (c *Client) Replace(ctx context.Context, obj Object) error {
	path, err := c.objectPath(obj.Class, obj.ID)
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPut, path, tenantQuery(obj.Tenant), obj, nil)
}

// Merge updates the properties obj has, keeping the others.
func (c *Client) Merge(ctx context.Context, obj Object) error {
	path, err := c.objectPath(obj.Class, obj.ID)
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPatch, path, tenantQuery(obj.Tenant), obj, nil)
}

// Delete deletes an object.
func (c *Client) Delete(ctx context.Context, class, id, tenant string) error {
	path, err := c.objectPath(class, id)
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodDelete, path, tenantQuery(tenant), nil, nil)
}

// BatchError is a batch's objects that Weaviate refused, by their index in
// the batch, with why.
type BatchError struct {
	Failed map[int]string
}

func (e *BatchError) Error() string {
	var first int = -1
	for i := range e.Failed {
		if first < 0 || i < first {
			first = i
		}
	}
	return fmt.Sprintf("weaviate: %d objects of the batch failed; object %d: %s", len(e.Failed), first, e.Failed[first])
}

// BatchCreate stores many objects in one request and returns their ids.
// Objects that fail do not stop the others: the error is a *BatchError
// naming them, and the ids returned are those of every object, stored or
// not.
func (c *Client) BatchCreate(ctx context.Context, objects []Object) ([]string, error) {
	for _, obj := range objects {
		if err := name("class", obj.Class); err != nil {
			return nil, err
		}
	}
	var out []struct {
		ID     string `json:"id"`
		Result struct {
			Errors *struct {
				Error []struct {
					Message string `json:"message"`
				} `json:"error"`
			} `json:"errors"`
		} `json:"result"`
	}
	err := c.do(ctx, http.MethodPost, "/v1/batch/objects", nil, map[string]any{"objects": objects}, &out)
	if err != nil {
		return nil, err
	}
	if len(out) != len(objects) {
		return nil, fmt.Errorf("weaviate: the batch of %d objects has %d results", len(objects), len(out))
	}
	ids := make([]string, len(out))
	var failed map[int]string
	for i, r := range out {
		ids[i] = r.ID
		if r.Result.Errors != nil && len(r.Result.Errors.Error) > 0 {
			if failed == nil {
				failed = map[int]string{}
			}
			var msgs []string
			for _, m := range r.Result.Errors.Error {
				msgs = append(msgs, m.Message)
			}
			failed[i] = strings.Join(msgs, "; ")
		}
	}
	if failed != nil {
		return ids, &BatchError{Failed: failed}
	}
	return ids, nil
}

// BatchDelete deletes the objects of a class a filter matches, up to the
// server's limit (10,000 by default), and returns how many matched and
// how many failed. dryRun counts them without deleting.
func (c *Client) BatchDelete(ctx context.Context, class string, where *Where, tenant string, dryRun bool) (matched, failed int64, err error) {
	if err := name("class", class); err != nil {
		return 0, 0, err
	}
	if where == nil {
		return 0, 0, fmt.Errorf("weaviate: BatchDelete needs a filter")
	}
	w, err := where.json()
	if err != nil {
		return 0, 0, err
	}
	var out struct {
		Results struct {
			Matches    int64 `json:"matches"`
			Failed     int64 `json:"failed"`
			Successful int64 `json:"successful"`
		} `json:"results"`
	}
	body := map[string]any{"match": map[string]any{"class": class, "where": w}, "output": "minimal", "dryRun": dryRun}
	err = c.do(ctx, http.MethodDelete, "/v1/batch/objects", tenantQuery(tenant), body, &out)
	return out.Results.Matches, out.Results.Failed, err
}
