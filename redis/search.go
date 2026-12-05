// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
)

// VectorField is a vector field's index settings.
type VectorField struct {
	// Algorithm is HNSW or FLAT.
	Algorithm string
	// Type is the element type, FLOAT32 by default; FLOAT64, FLOAT16 and
	// BFLOAT16 too, on servers that have them.
	Type string
	Dim  int
	// Distance is COSINE, L2 or IP.
	Distance string
	// M and EFConstruction tune HNSW; zero leaves the server's default.
	M              int
	EFConstruction int
	EFRuntime      int
	// InitialCap sizes the index up front.
	InitialCap int
}

// SchemaField is a field of a search index.
type SchemaField struct {
	// Name is a hash field, or a JSONPath such as $.title for a JSON index.
	Name string
	// As is the field's name in queries, which a JSONPath needs.
	As string
	// Type is TEXT, TAG, NUMERIC, GEO or VECTOR.
	Type     string
	Sortable bool
	// Separator is a TAG field's, a comma by default.
	Separator string
	// Vector is a VECTOR field's settings.
	Vector *VectorField
}

// IndexDef is a search index of hashes or JSON documents.
type IndexDef struct {
	Name string
	// On is HASH, the default, or JSON.
	On string
	// Prefixes are the key prefixes the index covers; none is every key.
	Prefixes []string
	Schema   []SchemaField
}

// CreateIndex creates a search index with FT.CREATE.
func (c *Client) CreateIndex(ctx context.Context, def IndexDef) error {
	if def.Name == "" || len(def.Schema) == 0 {
		return errors.New("redis: an index needs a name and a schema")
	}
	args := []any{"FT.CREATE", def.Name}
	if def.On != "" {
		args = append(args, "ON", def.On)
	}
	if len(def.Prefixes) > 0 {
		args = append(args, "PREFIX", len(def.Prefixes))
		for _, p := range def.Prefixes {
			args = append(args, p)
		}
	}
	args = append(args, "SCHEMA")
	for _, f := range def.Schema {
		if f.Name == "" || f.Type == "" {
			return errors.New("redis: a schema field needs a name and a type")
		}
		args = append(args, f.Name)
		if f.As != "" {
			args = append(args, "AS", f.As)
		}
		args = append(args, f.Type)
		if v := f.Vector; v != nil {
			if !strings.EqualFold(f.Type, "VECTOR") {
				return fmt.Errorf("redis: field %s has vector settings but type %s", f.Name, f.Type)
			}
			algo := v.Algorithm
			if algo == "" {
				algo = "HNSW"
			}
			typ := v.Type
			if typ == "" {
				typ = "FLOAT32"
			}
			attrs := []any{"TYPE", typ, "DIM", v.Dim, "DISTANCE_METRIC", v.Distance}
			if v.M > 0 {
				attrs = append(attrs, "M", v.M)
			}
			if v.EFConstruction > 0 {
				attrs = append(attrs, "EF_CONSTRUCTION", v.EFConstruction)
			}
			if v.EFRuntime > 0 {
				attrs = append(attrs, "EF_RUNTIME", v.EFRuntime)
			}
			if v.InitialCap > 0 {
				attrs = append(attrs, "INITIAL_CAP", v.InitialCap)
			}
			args = append(args, algo, len(attrs))
			args = append(args, attrs...)
		}
		if f.Separator != "" {
			args = append(args, "SEPARATOR", f.Separator)
		}
		if f.Sortable {
			args = append(args, "SORTABLE")
		}
	}
	_, err := c.Do(ctx, args...)
	return err
}

// DropIndex drops a search index, and the documents it covers if
// deleteDocs is true.
func (c *Client) DropIndex(ctx context.Context, name string, deleteDocs bool) error {
	args := []any{"FT.DROPINDEX", name}
	if deleteDocs {
		args = append(args, "DD")
	}
	_, err := c.Do(ctx, args...)
	return err
}

// Indexes lists the search indexes.
func (c *Client) Indexes(ctx context.Context) ([]string, error) {
	v, err := c.Do(ctx, "FT._LIST")
	if err != nil {
		return nil, err
	}
	items, _ := v.([]any)
	out := make([]string, 0, len(items))
	for _, item := range items {
		s, err := String(item)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// VectorBytes is a vector as a FLOAT32 vector field stores it in a hash:
// little-endian float32s.
func VectorBytes(v []float32) []byte {
	b := make([]byte, 4*len(v))
	for i, f := range v {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(f))
	}
	return b
}

// BytesVector reads a FLOAT32 vector back from its bytes.
func BytesVector(b []byte) ([]float32, error) {
	if len(b)%4 != 0 {
		return nil, fmt.Errorf("redis: %d bytes is not a FLOAT32 vector", len(b))
	}
	v := make([]float32, len(b)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
	}
	return v, nil
}

// Document is a search hit: its key, its score if the search has one, and
// the fields returned.
type Document struct {
	ID     string
	Score  float64
	Fields map[string]string
}

// SearchOptions are the options of Search.
type SearchOptions struct {
	// Return are the fields to return; none returns them all.
	Return []string
	// Offset and Limit page the results; a zero Limit is the server's
	// default, 10.
	Offset, Limit int
	// SortBy sorts by a field, Descending if set.
	SortBy     string
	Descending bool
	// Params are the query's $parameters, such as a vector's bytes.
	Params map[string]any
	// Dialect is the query dialect; zero is 2, which vector queries need.
	Dialect int
	// ScoreField, if set, is the field whose value is the Document's
	// Score, such as a KNN query's distance.
	ScoreField string
}

// Search runs FT.SEARCH and returns the total number of matches and the
// page of documents asked for.
func (c *Client) Search(ctx context.Context, index, query string, opts *SearchOptions) (int64, []Document, error) {
	if opts == nil {
		opts = &SearchOptions{}
	}
	args := []any{"FT.SEARCH", index, query}
	if len(opts.Return) > 0 {
		args = append(args, "RETURN", len(opts.Return))
		for _, f := range opts.Return {
			args = append(args, f)
		}
	}
	if opts.SortBy != "" {
		args = append(args, "SORTBY", opts.SortBy)
		if opts.Descending {
			args = append(args, "DESC")
		} else {
			args = append(args, "ASC")
		}
	}
	if opts.Limit > 0 || opts.Offset > 0 {
		limit := opts.Limit
		if limit == 0 {
			limit = 10
		}
		args = append(args, "LIMIT", opts.Offset, limit)
	}
	if len(opts.Params) > 0 {
		args = append(args, "PARAMS", 2*len(opts.Params))
		for _, k := range slices.Sorted(maps.Keys(opts.Params)) {
			args = append(args, k, opts.Params[k])
		}
	}
	dialect := opts.Dialect
	if dialect == 0 {
		dialect = 2
	}
	args = append(args, "DIALECT", dialect)
	v, err := c.Do(ctx, args...)
	if err != nil {
		return 0, nil, err
	}
	total, docs, err := parseSearch(v)
	if err != nil {
		return 0, nil, err
	}
	if opts.ScoreField != "" {
		for i := range docs {
			if s, ok := docs[i].Fields[opts.ScoreField]; ok {
				docs[i].Score, _ = strconv.ParseFloat(s, 64)
			}
		}
	}
	return total, docs, nil
}

// parseSearch reads an FT.SEARCH reply, in RESP2's form, an array of the
// total and then each key and its fields, or RESP3's, a map.
func parseSearch(v any) (int64, []Document, error) {
	switch r := v.(type) {
	case []any:
		if len(r) == 0 {
			return 0, nil, fmt.Errorf("%w: an empty search reply", ErrProtocol)
		}
		total, err := Int(r[0], nil)
		if err != nil {
			return 0, nil, err
		}
		var docs []Document
		for i := 1; i < len(r); i++ {
			id, err := String(r[i])
			if err != nil {
				return 0, nil, err
			}
			doc := Document{ID: id, Fields: map[string]string{}}
			if i+1 < len(r) {
				if fields, ok := r[i+1].([]any); ok {
					if doc.Fields, err = StringMap(fields); err != nil {
						return 0, nil, err
					}
					i++
				}
			}
			docs = append(docs, doc)
		}
		return total, docs, nil
	case Map:
		total, err := Int(r["total_results"], nil)
		if err != nil {
			return 0, nil, err
		}
		results, _ := r["results"].([]any)
		docs := make([]Document, 0, len(results))
		for _, item := range results {
			m, ok := item.(Map)
			if !ok {
				return 0, nil, fmt.Errorf("%w: a search result is a %T", ErrProtocol, item)
			}
			id, err := String(m["id"])
			if err != nil {
				return 0, nil, err
			}
			doc := Document{ID: id, Fields: map[string]string{}}
			if attrs, ok := m["extra_attributes"]; ok {
				if doc.Fields, err = StringMap(attrs); err != nil {
					return 0, nil, err
				}
			}
			if score, ok := m["score"]; ok {
				if f, ok := score.(float64); ok {
					doc.Score = f
				}
			}
			docs = append(docs, doc)
		}
		return total, docs, nil
	}
	return 0, nil, fmt.Errorf("%w: a search reply is a %T", ErrProtocol, v)
}

// KNN is a nearest-neighbour search of a vector field.
type KNN struct {
	Index string
	// Field is the vector field, by its name in queries.
	Field  string
	Vector []float32
	K      int
	// Filter narrows the candidates first, such as @genre:{drama}; empty
	// is every document.
	Filter string
	// Return are the fields to return besides the distance.
	Return []string
	// EFRuntime, if set, tunes an HNSW search.
	EFRuntime int
}

// KNN finds the K documents nearest a vector, nearest first, each with its
// distance as its Score.
func (c *Client) KNN(ctx context.Context, q KNN) ([]Document, error) {
	if q.K <= 0 || len(q.Vector) == 0 {
		return nil, errors.New("redis: KNN needs K and a vector")
	}
	if !identifier(q.Field) {
		return nil, fmt.Errorf("redis: %q is not a field name", q.Field)
	}
	filter := q.Filter
	if filter == "" {
		filter = "*"
	}
	knn := "KNN " + strconv.Itoa(q.K) + " @" + q.Field + " $caduceus_vec"
	if q.EFRuntime > 0 {
		knn += " EF_RUNTIME " + strconv.Itoa(q.EFRuntime)
	}
	query := "(" + filter + ")=>[" + knn + " AS __caduceus_score]"
	ret := q.Return
	if len(ret) > 0 {
		ret = append(slices.Clone(ret), "__caduceus_score")
	}
	_, docs, err := c.Search(ctx, q.Index, query, &SearchOptions{
		Return: ret, SortBy: "__caduceus_score", Limit: q.K,
		Params:     map[string]any{"caduceus_vec": VectorBytes(q.Vector)},
		ScoreField: "__caduceus_score",
	})
	for i := range docs {
		delete(docs[i].Fields, "__caduceus_score")
	}
	return docs, err
}

func identifier(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		b := s[i]
		if !(b == '_' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9') {
			return false
		}
	}
	return true
}
