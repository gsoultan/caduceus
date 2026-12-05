// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package milvus

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strconv"

	pw "github.com/gsoultan/caduceus/internal/protowire"
)

// IDs are primary keys: Int64 or VarChar, whichever the collection has.
type IDs struct {
	Int []int64
	Str []string
}

// Len is the number of ids.
func (ids IDs) Len() int { return len(ids.Int) + len(ids.Str) }

// At is id i, an int64 or a string.
func (ids IDs) At(i int) any {
	if ids.Str != nil {
		return ids.Str[i]
	}
	return ids.Int[i]
}

func decodeIDs(b []byte) (IDs, error) {
	var ids IDs
	err := pw.Each(b, func(f pw.Field) error {
		if f.Wire != pw.Bytes {
			return pw.ErrMalformed
		}
		switch f.Num {
		case 1:
			if ids.Int == nil {
				ids.Int = []int64{}
			}
			return pw.Each(f.Bytes, func(g pw.Field) error {
				n, err := g.Uvarints(nil)
				for _, x := range n {
					ids.Int = append(ids.Int, int64(x))
				}
				return err
			})
		case 2:
			if ids.Str == nil {
				ids.Str = []string{}
			}
			return pw.Each(f.Bytes, func(g pw.Field) error {
				if g.Wire != pw.Bytes {
					return pw.ErrMalformed
				}
				ids.Str = append(ids.Str, g.String())
				return nil
			})
		}
		return nil
	})
	if ids.Int != nil && ids.Str != nil {
		return IDs{}, pw.ErrMalformed
	}
	return ids, err
}

// MutationResult is what an insert, upsert or delete did.
type MutationResult struct {
	// IDs are the primary keys written, Milvus's own with AutoID.
	IDs IDs
	// Count is the rows inserted, upserted or deleted.
	Count int64
	// Timestamp is the write's hybrid timestamp.
	Timestamp uint64
}

func (c *Client) mutate(ctx context.Context, method, collection, partition string, columns []Column) (*MutationResult, error) {
	if len(columns) == 0 {
		return nil, fmt.Errorf("milvus: %s needs columns", method)
	}
	rows := -1
	for i := range columns {
		if columns[i].Dynamic {
			continue
		}
		n := columns[i].Len()
		if rows >= 0 && n != rows {
			return nil, fmt.Errorf("milvus: column %s has %d rows, not %d", columns[i].Name, n, rows)
		}
		rows = n
	}
	if rows < 0 {
		rows = columns[0].Len()
	}
	res := &MutationResult{}
	err := c.call(ctx, method, func(e *pw.Encoder) error {
		c.db(e, 2)
		e.String(3, collection)
		if partition != "" {
			e.String(4, partition)
		}
		for i := range columns {
			if err := encodeColumn(e, &columns[i]); err != nil {
				return err
			}
		}
		e.Uvarint(7, uint64(rows))
		return nil
	}, func(f pw.Field) error {
		switch f.Num {
		case 2:
			ids, err := decodeIDs(f.Bytes)
			res.IDs = ids
			return err
		case 6, 7, 8:
			if f.Varint > 0 {
				res.Count = f.Int64()
			}
		case 9:
			res.Timestamp = f.Varint
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// Insert inserts rows, given column by column, into a collection, or into
// one of its partitions if partition is not empty.
func (c *Client) Insert(ctx context.Context, collection, partition string, columns ...Column) (*MutationResult, error) {
	return c.mutate(ctx, "Insert", collection, partition, columns)
}

// Upsert inserts rows, replacing those with the same primary keys.
func (c *Client) Upsert(ctx context.Context, collection, partition string, columns ...Column) (*MutationResult, error) {
	return c.mutate(ctx, "Upsert", collection, partition, columns)
}

// Delete deletes the rows a boolean expression matches, such as
// id in [1, 2, 3], and returns how many.
func (c *Client) Delete(ctx context.Context, collection, partition, expr string) (int64, error) {
	if expr == "" {
		return 0, fmt.Errorf("milvus: Delete needs an expression")
	}
	var n int64
	err := c.call(ctx, "Delete", func(e *pw.Encoder) error {
		c.db(e, 2)
		e.String(3, collection)
		if partition != "" {
			e.String(4, partition)
		}
		e.String(5, expr)
		return nil
	}, func(f pw.Field) error {
		if f.Num == 7 {
			n = f.Int64()
		}
		return nil
	})
	return n, err
}

// Query is a scalar query.
type Query struct {
	// Filter is a boolean expression, such as age > 20 and tag == "x".
	// Without one, Limit is required.
	Filter string
	// OutputFields are the fields to return; * is all of them.
	OutputFields []string
	Partitions   []string
	Limit        int
	Offset       int
	// Consistency, if set, overrides the collection's.
	Consistency *ConsistencyLevel
}

// Query returns the rows a filter matches.
func (c *Client) Query(ctx context.Context, collection string, q Query) (*ResultSet, error) {
	rs := &ResultSet{}
	err := c.call(ctx, "Query", func(e *pw.Encoder) error {
		c.db(e, 2)
		e.String(3, collection)
		e.String(4, q.Filter)
		for _, f := range q.OutputFields {
			e.String(5, f)
		}
		for _, p := range q.Partitions {
			e.String(6, p)
		}
		if q.Limit > 0 {
			kv(e, 9, "limit", strconv.Itoa(q.Limit))
		}
		if q.Offset > 0 {
			kv(e, 9, "offset", strconv.Itoa(q.Offset))
		}
		consistency(e, q.Consistency, 11, 12)
		return nil
	}, func(f pw.Field) error {
		if f.Num == 2 {
			if f.Wire != pw.Bytes {
				return pw.ErrMalformed
			}
			col, err := decodeColumn(f.Bytes)
			if err != nil {
				return err
			}
			rs.Columns = append(rs.Columns, col)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rs, nil
}

func consistency(e *pw.Encoder, level *ConsistencyLevel, field, useDefault int) {
	if level == nil {
		e.Bool(useDefault, true)
		return
	}
	e.Uvarint(field, uint64(*level))
}

// Search is a vector search.
type Search struct {
	// Field is the vector field to search; empty is the collection's only
	// one.
	Field string
	// Vectors are the dense query vectors, or Sparse the sparse ones.
	Vectors [][]float32
	Sparse  []SparseVector
	// Limit is the number of hits per query vector.
	Limit  int
	Offset int
	// Metric, if set, must match the index's.
	Metric string
	// Params are the index type's search parameters, such as ef for HNSW
	// or nprobe for IVF.
	Params map[string]any
	// Filter is a boolean expression the hits must match.
	Filter       string
	OutputFields []string
	Partitions   []string
	// GroupBy, if set, returns the best hit per value of this field.
	GroupBy     string
	Consistency *ConsistencyLevel
}

// Hit is a search result.
type Hit struct {
	ID    any
	Score float32
	// Fields are the hit's output fields.
	Fields map[string]any
}

// Placeholder types.
const (
	placeholderFloatVector  = 101
	placeholderSparseVector = 104
)

// Search finds the nearest rows to each query vector: the hits for each
// query, best first.
func (c *Client) Search(ctx context.Context, collection string, s Search) ([][]Hit, error) {
	if s.Limit <= 0 {
		return nil, fmt.Errorf("milvus: Search needs a Limit")
	}
	var group pw.Encoder
	var nq int
	group.Message(1, func(p *pw.Encoder) {
		p.String(1, "$0")
		switch {
		case len(s.Sparse) > 0:
			p.Uvarint(2, placeholderSparseVector)
			for _, v := range s.Sparse {
				b, _, err := encodeSparse(v)
				if err != nil {
					b = nil
				}
				p.BytesField(3, b)
			}
			nq = len(s.Sparse)
		default:
			p.Uvarint(2, placeholderFloatVector)
			for _, v := range s.Vectors {
				b := make([]byte, 4*len(v))
				for i, x := range v {
					binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(x))
				}
				p.BytesField(3, b)
			}
			nq = len(s.Vectors)
		}
	})
	if nq == 0 {
		return nil, fmt.Errorf("milvus: Search needs query vectors")
	}
	for i, v := range s.Sparse {
		if _, _, err := encodeSparse(v); err != nil {
			return nil, fmt.Errorf("milvus: sparse vector %d: %w", i, err)
		}
	}
	params := "{}"
	if len(s.Params) > 0 {
		b, err := json.Marshal(s.Params)
		if err != nil {
			return nil, fmt.Errorf("milvus: search params: %w", err)
		}
		params = string(b)
	}
	var (
		scores []float32
		ids    IDs
		topks  []uint64
		rs     ResultSet
	)
	err := c.call(ctx, "Search", func(e *pw.Encoder) error {
		c.db(e, 2)
		e.String(3, collection)
		for _, p := range s.Partitions {
			e.String(4, p)
		}
		e.String(5, s.Filter)
		e.BytesField(6, group.Buf)
		e.Uvarint(7, 1) // BoolExprV1
		for _, f := range s.OutputFields {
			e.String(8, f)
		}
		if s.Field != "" {
			kv(e, 9, "anns_field", s.Field)
		}
		kv(e, 9, "topk", strconv.Itoa(s.Limit))
		if s.Metric != "" {
			kv(e, 9, "metric_type", s.Metric)
		}
		kv(e, 9, "params", params)
		kv(e, 9, "round_decimal", "-1")
		if s.Offset > 0 {
			kv(e, 9, "offset", strconv.Itoa(s.Offset))
		}
		if s.GroupBy != "" {
			kv(e, 9, "group_by_field", s.GroupBy)
		}
		e.Int64(12, int64(nq))
		consistency(e, s.Consistency, 14, 15)
		return nil
	}, func(f pw.Field) error {
		if f.Num != 2 {
			return nil
		}
		if f.Wire != pw.Bytes {
			return pw.ErrMalformed
		}
		return pw.Each(f.Bytes, func(g pw.Field) error {
			var err error
			switch g.Num {
			case 3:
				if g.Wire != pw.Bytes {
					return pw.ErrMalformed
				}
				var col Column
				if col, err = decodeColumn(g.Bytes); err == nil {
					rs.Columns = append(rs.Columns, col)
				}
			case 4:
				scores, err = g.Floats(scores)
			case 5:
				if g.Wire != pw.Bytes {
					return pw.ErrMalformed
				}
				ids, err = decodeIDs(g.Bytes)
			case 6:
				topks, err = g.Uvarints(topks)
			}
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	if ids.Len() != len(scores) {
		return nil, fmt.Errorf("milvus: %d ids for %d scores: %w", ids.Len(), len(scores), pw.ErrMalformed)
	}
	if n := rs.Len(); n != 0 && n != len(scores) {
		return nil, fmt.Errorf("milvus: %d rows of fields for %d hits: %w", n, len(scores), pw.ErrMalformed)
	}
	out := make([][]Hit, nq)
	at := 0
	for q := range out {
		if q >= len(topks) {
			break
		}
		k := topks[q]
		if k > uint64(len(scores)-at) {
			return nil, fmt.Errorf("milvus: the result counts do not add up: %w", pw.ErrMalformed)
		}
		hits := make([]Hit, k)
		for i := range hits {
			hits[i] = Hit{ID: ids.At(at), Score: scores[at]}
			if len(rs.Columns) > 0 {
				hits[i].Fields = rs.Row(at)
			}
			at++
		}
		out[q] = hits
	}
	return out, nil
}
