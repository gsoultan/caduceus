// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package qdrant

import (
	"context"
	"fmt"
	"sort"

	pw "github.com/gsoultan/caduceus/internal/protowire"
)

// Distance is how vectors are compared.
type Distance int

// The distances Qdrant has.
const (
	Cosine    Distance = 1
	Euclid    Distance = 2
	Dot       Distance = 3
	Manhattan Distance = 4
)

// VectorParams describe a collection's vectors.
type VectorParams struct {
	Size     uint64
	Distance Distance
	// OnDisk keeps the vectors on disk rather than in memory.
	OnDisk bool
}

func (p VectorParams) encode(e *pw.Encoder) {
	e.Uvarint(1, p.Size)
	e.Uvarint(2, uint64(p.Distance))
	if p.OnDisk {
		e.Bool(5, true)
	}
}

// CollectionConfig is a collection to create.
type CollectionConfig struct {
	Name string
	// Vectors, for a collection of one unnamed vector per point; or
	// NamedVectors, for several, by name.
	Vectors      *VectorParams
	NamedVectors map[string]VectorParams
	// SparseVectors are the names of the sparse vectors, such as for BM25
	// or SPLADE.
	SparseVectors []string
	// ShardNumber and ReplicationFactor, if not zero, set how the
	// collection is spread over a cluster.
	ShardNumber       uint32
	ReplicationFactor uint32
	// OnDiskPayload keeps payloads on disk.
	OnDiskPayload bool
}

// CreateCollection creates a collection.
func (c *Client) CreateCollection(ctx context.Context, config CollectionConfig) error {
	switch {
	case config.Vectors != nil && len(config.NamedVectors) > 0:
		return fmt.Errorf("qdrant: a collection takes Vectors or NamedVectors, not both")
	case config.Vectors == nil && len(config.NamedVectors) == 0 && len(config.SparseVectors) == 0:
		return fmt.Errorf("qdrant: a collection needs Vectors, NamedVectors or SparseVectors")
	}
	return c.call(ctx, "/qdrant.Collections/Create", func(e *pw.Encoder) error {
		e.String(1, config.Name)
		if config.ShardNumber > 0 {
			e.Uvarint(7, uint64(config.ShardNumber))
		}
		if config.OnDiskPayload {
			e.Bool(8, true)
		}
		if config.Vectors != nil || len(config.NamedVectors) > 0 {
			e.Message(10, func(e *pw.Encoder) {
				if config.Vectors != nil {
					e.Message(1, config.Vectors.encode)
					return
				}
				e.Message(2, func(e *pw.Encoder) {
					names := make([]string, 0, len(config.NamedVectors))
					for name := range config.NamedVectors {
						names = append(names, name)
					}
					sort.Strings(names)
					for _, name := range names {
						e.Message(1, func(e *pw.Encoder) {
							e.String(1, name)
							e.Message(2, config.NamedVectors[name].encode)
						})
					}
				})
			})
		}
		if config.ReplicationFactor > 0 {
			e.Uvarint(11, uint64(config.ReplicationFactor))
		}
		if len(config.SparseVectors) > 0 {
			e.Message(16, func(e *pw.Encoder) {
				for _, name := range config.SparseVectors {
					e.Message(1, func(e *pw.Encoder) {
						e.String(1, name)
						e.Message(2, func(e *pw.Encoder) {})
					})
				}
			})
		}
		return nil
	}, nil)
}

// DeleteCollection deletes a collection. A missing one is not an error.
func (c *Client) DeleteCollection(ctx context.Context, name string) error {
	return c.call(ctx, "/qdrant.Collections/Delete", func(e *pw.Encoder) error {
		e.String(1, name)
		return nil
	}, nil)
}

// CollectionExists reports whether a collection exists.
func (c *Client) CollectionExists(ctx context.Context, name string) (bool, error) {
	var exists bool
	err := c.call(ctx, "/qdrant.Collections/CollectionExists", func(e *pw.Encoder) error {
		e.String(1, name)
		return nil
	}, func(b []byte) error {
		return pw.Each(b, func(f pw.Field) error {
			if f.Num == 1 && f.Wire == pw.Bytes {
				return pw.Each(f.Bytes, func(f pw.Field) error {
					if f.Num == 1 {
						exists = f.Bool()
					}
					return nil
				})
			}
			return nil
		})
	})
	return exists, err
}

// ListCollections lists the collections' names.
func (c *Client) ListCollections(ctx context.Context) ([]string, error) {
	var names []string
	err := c.call(ctx, "/qdrant.Collections/List", nil, func(b []byte) error {
		return pw.Each(b, func(f pw.Field) error {
			if f.Num == 1 && f.Wire == pw.Bytes {
				return pw.Each(f.Bytes, func(f pw.Field) error {
					if f.Num == 1 {
						names = append(names, f.String())
					}
					return nil
				})
			}
			return nil
		})
	})
	return names, err
}

// CollectionStatus is a collection's health.
type CollectionStatus int

// The statuses: Green is ready; Yellow is optimizing; Red failed; Grey has
// optimizations pending.
const (
	StatusGreen  CollectionStatus = 1
	StatusYellow CollectionStatus = 2
	StatusRed    CollectionStatus = 3
	StatusGrey   CollectionStatus = 4
)

// CollectionInfo is what Qdrant says of a collection.
type CollectionInfo struct {
	Status              CollectionStatus
	PointsCount         uint64
	IndexedVectorsCount uint64
	SegmentsCount       uint64
}

// Collection describes a collection; a missing one is IsNotFound.
func (c *Client) Collection(ctx context.Context, name string) (CollectionInfo, error) {
	var info CollectionInfo
	err := c.call(ctx, "/qdrant.Collections/Get", func(e *pw.Encoder) error {
		e.String(1, name)
		return nil
	}, func(b []byte) error {
		return pw.Each(b, func(f pw.Field) error {
			if f.Num != 1 || f.Wire != pw.Bytes {
				return nil
			}
			return pw.Each(f.Bytes, func(f pw.Field) error {
				switch f.Num {
				case 1:
					info.Status = CollectionStatus(f.Varint)
				case 4:
					info.SegmentsCount = f.Varint
				case 9:
					info.PointsCount = f.Varint
				case 10:
					info.IndexedVectorsCount = f.Varint
				}
				return nil
			})
		})
	})
	return info, err
}

// FieldType is the kind of a payload index.
type FieldType int

// The payload index kinds.
const (
	FieldKeyword  FieldType = 0
	FieldInteger  FieldType = 1
	FieldFloat    FieldType = 2
	FieldGeo      FieldType = 3
	FieldText     FieldType = 4
	FieldBool     FieldType = 5
	FieldDatetime FieldType = 6
	FieldUUID     FieldType = 7
)

// CreateFieldIndex indexes a payload field, which filtering on it needs
// for speed and, for MatchText, at all. It waits for the index to be built.
func (c *Client) CreateFieldIndex(ctx context.Context, collection, field string, kind FieldType) error {
	return c.call(ctx, "/qdrant.Points/CreateFieldIndex", func(e *pw.Encoder) error {
		e.String(1, collection)
		e.Bool(2, true)
		e.String(3, field)
		e.Uvarint(4, uint64(kind))
		return nil
	}, nil)
}
