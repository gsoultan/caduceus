// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package qdrant

import (
	"context"
	"fmt"
	"sort"

	pw "github.com/gsoultan/caduceus/internal/protowire"
)

// ID is a point's id: a number, or a UUID in its text form.
type ID struct {
	Num  uint64
	UUID string
}

// NumID makes a numeric id.
func NumID(n uint64) ID { return ID{Num: n} }

// UUIDID makes a UUID id, such as "5c56c793-69f3-4fbf-87e6-c4bf54c28c26".
func UUIDID(uuid string) ID { return ID{UUID: uuid} }

func (id ID) String() string {
	if id.UUID != "" {
		return id.UUID
	}
	return fmt.Sprint(id.Num)
}

func (id ID) encode(e *pw.Encoder, field int) {
	e.Message(field, func(e *pw.Encoder) {
		if id.UUID != "" {
			e.String(2, id.UUID)
		} else {
			e.Uvarint(1, id.Num)
		}
	})
}

func decodeID(b []byte) (ID, error) {
	var id ID
	err := pw.Each(b, func(f pw.Field) error {
		switch f.Num {
		case 1:
			id.Num = f.Varint
		case 2:
			id.UUID = f.String()
		}
		return nil
	})
	return id, err
}

// Sparse is a sparse vector: Values at Indices, zeros elsewhere.
type Sparse struct {
	Indices []uint32
	Values  []float32
}

// Point is a point of a collection: its id, its vector or named vectors,
// and its payload.
type Point struct {
	ID ID
	// Vector is the point's vector in a collection of one unnamed vector.
	Vector []float32
	// Vectors are its named dense vectors, and SparseVectors its named
	// sparse ones.
	Vectors       map[string][]float32
	SparseVectors map[string]Sparse
	// Payload is the point's data: values of JSON's types, as Go's: nil,
	// bool, int64, float64, string, []any and map[string]any. Any Go
	// integer, float, slice or string-keyed map can be written.
	Payload map[string]any
}

func encodeDense(e *pw.Encoder, v []float32) {
	// The dense oneof of Vector, field 101.
	e.Message(101, func(e *pw.Encoder) { e.PackedFloats(1, v) })
}

func encodeSparse(e *pw.Encoder, s Sparse) {
	e.Message(102, func(e *pw.Encoder) {
		e.PackedFloats(1, s.Values)
		idx := make([]uint64, len(s.Indices))
		for i, x := range s.Indices {
			idx[i] = uint64(x)
		}
		e.PackedUvarints(2, idx)
	})
}

func (p *Point) encode(e *pw.Encoder) error {
	p.ID.encode(e, 1)
	if err := encodeMap(e, 3, p.Payload, 0); err != nil {
		return err
	}
	if p.Vector == nil && len(p.Vectors) == 0 && len(p.SparseVectors) == 0 {
		return nil
	}
	if p.Vector != nil && (len(p.Vectors) > 0 || len(p.SparseVectors) > 0) {
		return fmt.Errorf("qdrant: point %v has both an unnamed vector and named ones", p.ID)
	}
	e.Message(4, func(e *pw.Encoder) {
		if p.Vector != nil {
			e.Message(1, func(e *pw.Encoder) { encodeDense(e, p.Vector) })
			return
		}
		e.Message(2, func(e *pw.Encoder) {
			names := make([]string, 0, len(p.Vectors)+len(p.SparseVectors))
			for name := range p.Vectors {
				names = append(names, name)
			}
			for name := range p.SparseVectors {
				names = append(names, name)
			}
			sort.Strings(names)
			for _, name := range names {
				e.Message(1, func(e *pw.Encoder) {
					e.String(1, name)
					e.Message(2, func(e *pw.Encoder) {
						if v, ok := p.Vectors[name]; ok {
							encodeDense(e, v)
						} else {
							encodeSparse(e, p.SparseVectors[name])
						}
					})
				})
			}
		})
	})
	return nil
}

// decodeVectorOutput reads a VectorOutput: dense data or a sparse vector.
func decodeVectorOutput(b []byte) (dense []float32, sparse *Sparse, err error) {
	var legacyIndices []uint32
	err = pw.Each(b, func(f pw.Field) error {
		var err error
		switch f.Num {
		case 1: // deprecated data
			dense, err = f.Floats(dense)
		case 2: // deprecated sparse indices
			err = pw.Each(f.Bytes, func(f pw.Field) error {
				var idx []uint64
				idx, err := f.Uvarints(idx)
				for _, x := range idx {
					legacyIndices = append(legacyIndices, uint32(x))
				}
				return err
			})
		case 101:
			dense = dense[:0]
			err = pw.Each(f.Bytes, func(f pw.Field) error {
				if f.Num == 1 {
					var err error
					dense, err = f.Floats(dense)
					return err
				}
				return nil
			})
		case 102:
			sparse = &Sparse{}
			err = pw.Each(f.Bytes, func(f pw.Field) error {
				var err error
				switch f.Num {
				case 1:
					sparse.Values, err = f.Floats(sparse.Values)
				case 2:
					var idx []uint64
					idx, err = f.Uvarints(idx)
					for _, x := range idx {
						sparse.Indices = append(sparse.Indices, uint32(x))
					}
				}
				return err
			})
		}
		return err
	})
	if sparse == nil && legacyIndices != nil {
		sparse, dense = &Sparse{Indices: legacyIndices, Values: dense}, nil
	}
	if sparse != nil {
		dense = nil
	}
	return dense, sparse, err
}

// decodeVectors reads a VectorsOutput into p.
func (p *Point) decodeVectors(b []byte) error {
	return pw.Each(b, func(f pw.Field) error {
		switch f.Num {
		case 1:
			dense, _, err := decodeVectorOutput(f.Bytes)
			p.Vector = dense
			return err
		case 2:
			return pw.Each(f.Bytes, func(entry pw.Field) error {
				if entry.Num != 1 {
					return nil
				}
				var name string
				var vb []byte
				if err := pw.Each(entry.Bytes, func(f pw.Field) error {
					switch f.Num {
					case 1:
						name = f.String()
					case 2:
						vb = f.Bytes
					}
					return nil
				}); err != nil {
					return err
				}
				dense, sparse, err := decodeVectorOutput(vb)
				if err != nil {
					return err
				}
				if sparse != nil {
					if p.SparseVectors == nil {
						p.SparseVectors = map[string]Sparse{}
					}
					p.SparseVectors[name] = *sparse
					return nil
				}
				if p.Vectors == nil {
					p.Vectors = map[string][]float32{}
				}
				p.Vectors[name] = dense
				return nil
			})
		}
		return nil
	})
}

// decodePoint reads a RetrievedPoint or a ScoredPoint, whose vectors are
// field vectorsField and score field scoreField (0 for none).
func decodePoint(b []byte, vectorsField, scoreField int) (ScoredPoint, error) {
	var sp ScoredPoint
	err := pw.Each(b, func(f pw.Field) error {
		var err error
		switch f.Num {
		case 1:
			sp.ID, err = decodeID(f.Bytes)
		case 2:
			if sp.Payload == nil {
				sp.Payload = map[string]any{}
			}
			err = decodeMapEntry(f.Bytes, sp.Payload, 0)
		case vectorsField:
			err = sp.decodeVectors(f.Bytes)
		case scoreField:
			sp.Score = f.Float()
		}
		return err
	})
	return sp, err
}

// ScoredPoint is a point a search found, and how near it is.
type ScoredPoint struct {
	Point
	Score float32
}

// Upsert writes points, replacing those with the same ids. With wait, it
// returns once the points are written and searchable; without, once they
// are accepted.
func (c *Client) Upsert(ctx context.Context, collection string, points []Point, wait bool) error {
	return c.call(ctx, "/qdrant.Points/Upsert", func(e *pw.Encoder) error {
		e.String(1, collection)
		e.Bool(2, wait)
		for i := range points {
			var err error
			e.Message(3, func(e *pw.Encoder) { err = points[i].encode(e) })
			if err != nil {
				return err
			}
		}
		return nil
	}, nil)
}

// Get reads the points with ids, those that exist, with their payloads and,
// if withVectors, their vectors.
func (c *Client) Get(ctx context.Context, collection string, ids []ID, withVectors bool) ([]Point, error) {
	var out []Point
	err := c.call(ctx, "/qdrant.Points/Get", func(e *pw.Encoder) error {
		e.String(1, collection)
		for _, id := range ids {
			id.encode(e, 2)
		}
		e.Message(4, func(e *pw.Encoder) { e.Bool(1, true) })
		e.Message(5, func(e *pw.Encoder) { e.Bool(1, withVectors) })
		return nil
	}, func(b []byte) error {
		return pw.Each(b, func(f pw.Field) error {
			if f.Num != 1 {
				return nil
			}
			sp, err := decodePoint(f.Bytes, 4, 0)
			out = append(out, sp.Point)
			return err
		})
	})
	return out, err
}

// Delete deletes the points with ids.
func (c *Client) Delete(ctx context.Context, collection string, ids []ID, wait bool) error {
	return c.deletePoints(ctx, collection, wait, func(e *pw.Encoder) error {
		e.Message(1, func(e *pw.Encoder) {
			for _, id := range ids {
				id.encode(e, 1)
			}
		})
		return nil
	})
}

// DeleteWhere deletes the points filter selects.
func (c *Client) DeleteWhere(ctx context.Context, collection string, filter Filter, wait bool) error {
	return c.deletePoints(ctx, collection, wait, func(e *pw.Encoder) error { return filter.encode(e, 2) })
}

func (c *Client) deletePoints(ctx context.Context, collection string, wait bool, selector func(*pw.Encoder) error) error {
	return c.call(ctx, "/qdrant.Points/Delete", func(e *pw.Encoder) error {
		e.String(1, collection)
		e.Bool(2, wait)
		var err error
		e.Message(3, func(e *pw.Encoder) { err = selector(e) })
		return err
	}, nil)
}

// SetPayload merges payload into the payloads of the points with ids.
func (c *Client) SetPayload(ctx context.Context, collection string, ids []ID, payload map[string]any, wait bool) error {
	return c.call(ctx, "/qdrant.Points/SetPayload", func(e *pw.Encoder) error {
		e.String(1, collection)
		e.Bool(2, wait)
		if err := encodeMap(e, 3, payload, 0); err != nil {
			return err
		}
		e.Message(5, func(e *pw.Encoder) {
			e.Message(1, func(e *pw.Encoder) {
				for _, id := range ids {
					id.encode(e, 1)
				}
			})
		})
		return nil
	}, nil)
}

// Search is a nearest-neighbour search.
type Search struct {
	// Vector is what to search near. VectorName names which of the
	// collection's named vectors to compare it with; empty for the unnamed
	// one.
	Vector     []float32
	VectorName string
	// Filter, if set, limits the search to the points it selects.
	Filter *Filter
	// Limit is how many to return, and Offset how many of the nearest to
	// skip first.
	Limit  uint64
	Offset uint64
	// ScoreThreshold, if set, leaves out points scoring worse.
	ScoreThreshold *float32
	// WithPayload and WithVectors return those with each point.
	WithPayload bool
	WithVectors bool
	// HNSWEf widens the search for better recall at more cost; Exact
	// compares with every point instead of using the index.
	HNSWEf uint64
	Exact  bool
}

// Search finds the points nearest a vector.
func (c *Client) Search(ctx context.Context, collection string, s Search) ([]ScoredPoint, error) {
	if s.Limit == 0 {
		s.Limit = 10
	}
	var out []ScoredPoint
	err := c.call(ctx, "/qdrant.Points/Search", func(e *pw.Encoder) error {
		e.String(1, collection)
		e.PackedFloats(2, s.Vector)
		if err := s.Filter.encode(e, 3); err != nil {
			return err
		}
		e.Uvarint(4, s.Limit)
		e.Message(6, func(e *pw.Encoder) { e.Bool(1, s.WithPayload) })
		if s.HNSWEf > 0 || s.Exact {
			e.Message(7, func(e *pw.Encoder) {
				if s.HNSWEf > 0 {
					e.Uvarint(1, s.HNSWEf)
				}
				if s.Exact {
					e.Bool(2, true)
				}
			})
		}
		if s.ScoreThreshold != nil {
			e.Float(8, *s.ScoreThreshold)
		}
		if s.Offset > 0 {
			e.Uvarint(9, s.Offset)
		}
		if s.VectorName != "" {
			e.String(10, s.VectorName)
		}
		e.Message(11, func(e *pw.Encoder) { e.Bool(1, s.WithVectors) })
		return nil
	}, func(b []byte) error {
		return pw.Each(b, func(f pw.Field) error {
			if f.Num != 1 {
				return nil
			}
			sp, err := decodePoint(f.Bytes, 6, 3)
			out = append(out, sp)
			return err
		})
	})
	return out, err
}

// Scroll reads a page of the points filter selects (all, for nil), in id
// order from offset (the start, for nil), and returns the offset of the
// next page, nil after the last.
func (c *Client) Scroll(ctx context.Context, collection string, filter *Filter, offset *ID, limit uint32, withVectors bool) (points []Point, next *ID, err error) {
	err = c.call(ctx, "/qdrant.Points/Scroll", func(e *pw.Encoder) error {
		e.String(1, collection)
		if err := filter.encode(e, 2); err != nil {
			return err
		}
		if offset != nil {
			offset.encode(e, 3)
		}
		if limit > 0 {
			e.Uvarint(4, uint64(limit))
		}
		e.Message(6, func(e *pw.Encoder) { e.Bool(1, true) })
		e.Message(7, func(e *pw.Encoder) { e.Bool(1, withVectors) })
		return nil
	}, func(b []byte) error {
		return pw.Each(b, func(f pw.Field) error {
			switch f.Num {
			case 1:
				id, err := decodeID(f.Bytes)
				next = &id
				return err
			case 2:
				sp, err := decodePoint(f.Bytes, 4, 0)
				points = append(points, sp.Point)
				return err
			}
			return nil
		})
	})
	return points, next, err
}

// Count counts the points filter selects (all, for nil). Without exact, the
// count may be an estimate.
func (c *Client) Count(ctx context.Context, collection string, filter *Filter, exact bool) (uint64, error) {
	var n uint64
	err := c.call(ctx, "/qdrant.Points/Count", func(e *pw.Encoder) error {
		e.String(1, collection)
		if err := filter.encode(e, 2); err != nil {
			return err
		}
		e.Bool(3, exact)
		return nil
	}, func(b []byte) error {
		return pw.Each(b, func(f pw.Field) error {
			if f.Num == 1 {
				return pw.Each(f.Bytes, func(f pw.Field) error {
					if f.Num == 1 {
						n = f.Varint
					}
					return nil
				})
			}
			return nil
		})
	})
	return n, err
}
