// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package milvus

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	pw "github.com/gsoultan/caduceus/internal/protowire"
)

// DataType is a field's type.
type DataType int32

// Data types.
const (
	Bool              DataType = 1
	Int8              DataType = 2
	Int16             DataType = 3
	Int32             DataType = 4
	Int64             DataType = 5
	Float             DataType = 10
	Double            DataType = 11
	VarChar           DataType = 21
	Array             DataType = 22
	JSON              DataType = 23
	BinaryVector      DataType = 100
	FloatVector       DataType = 101
	Float16Vector     DataType = 102
	BFloat16Vector    DataType = 103
	SparseFloatVector DataType = 104
)

var typeNames = map[DataType]string{
	Bool: "Bool", Int8: "Int8", Int16: "Int16", Int32: "Int32", Int64: "Int64", Float: "Float",
	Double: "Double", VarChar: "VarChar", Array: "Array", JSON: "JSON", BinaryVector: "BinaryVector",
	FloatVector: "FloatVector", Float16Vector: "Float16Vector", BFloat16Vector: "BFloat16Vector",
	SparseFloatVector: "SparseFloatVector",
}

func (t DataType) String() string {
	if s, ok := typeNames[t]; ok {
		return s
	}
	return "DataType(" + strconv.Itoa(int(t)) + ")"
}

// ConsistencyLevel is how fresh a read must be.
type ConsistencyLevel int32

// Consistency levels.
const (
	Strong     ConsistencyLevel = 0
	Session    ConsistencyLevel = 1
	Bounded    ConsistencyLevel = 2
	Eventually ConsistencyLevel = 3
)

// Field is a field of a collection's schema.
type Field struct {
	Name        string
	Description string
	Type        DataType
	// PrimaryKey marks the primary key, an Int64 or a VarChar; AutoID has
	// Milvus assign it.
	PrimaryKey bool
	AutoID     bool
	// Dim is a vector's dimension; sparse vectors have none.
	Dim int
	// MaxLength is a VarChar's limit in bytes, which Milvus requires.
	MaxLength int
	// ElementType and MaxCapacity are an Array's.
	ElementType DataType
	MaxCapacity int
	// PartitionKey partitions the collection by this field.
	PartitionKey bool
	// Nullable lets the field be NULL.
	Nullable bool
}

// Schema is a collection's schema.
type Schema struct {
	Name        string
	Description string
	Fields      []Field
	// EnableDynamicField keeps fields not in the schema, in the hidden
	// JSON field $meta.
	EnableDynamicField bool
}

// CollectionOptions are the options of CreateCollection.
type CollectionOptions struct {
	// Shards is the number of shards; zero is Milvus's default.
	Shards int32
	// Consistency is the collection's default consistency level.
	Consistency ConsistencyLevel
	// Properties are collection properties, such as collection.ttl.seconds.
	Properties map[string]string
}

func encodeSchema(e *pw.Encoder, s *Schema) error {
	if s.Name == "" {
		return fmt.Errorf("milvus: the schema needs a name")
	}
	e.String(1, s.Name)
	if s.Description != "" {
		e.String(2, s.Description)
	}
	for _, f := range s.Fields {
		if f.Name == "" || f.Type == 0 {
			return fmt.Errorf("milvus: a field needs a name and a type")
		}
		e.Message(4, func(m *pw.Encoder) {
			m.String(2, f.Name)
			m.Bool(3, f.PrimaryKey)
			if f.Description != "" {
				m.String(4, f.Description)
			}
			m.Uvarint(5, uint64(f.Type))
			if f.Dim > 0 {
				kv(m, 6, "dim", strconv.Itoa(f.Dim))
			}
			if f.MaxLength > 0 {
				kv(m, 6, "max_length", strconv.Itoa(f.MaxLength))
			}
			if f.MaxCapacity > 0 {
				kv(m, 6, "max_capacity", strconv.Itoa(f.MaxCapacity))
			}
			m.Bool(8, f.AutoID)
			if f.ElementType != 0 {
				m.Uvarint(10, uint64(f.ElementType))
			}
			m.Bool(13, f.PartitionKey)
			m.Bool(15, f.Nullable)
		})
	}
	e.Bool(5, s.EnableDynamicField)
	return nil
}

func decodeSchema(b []byte) (*Schema, error) {
	s := &Schema{}
	err := pw.Each(b, func(f pw.Field) error {
		switch f.Num {
		case 1:
			s.Name = f.String()
		case 2:
			s.Description = f.String()
		case 4:
			if f.Wire != pw.Bytes {
				return pw.ErrMalformed
			}
			var fs Field
			dynamic := false
			err := pw.Each(f.Bytes, func(g pw.Field) error {
				switch g.Num {
				case 2:
					fs.Name = g.String()
				case 3:
					fs.PrimaryKey = g.Bool()
				case 4:
					fs.Description = g.String()
				case 5:
					fs.Type = DataType(g.Varint)
				case 6:
					k, v, err := readKV(g.Bytes)
					if err != nil {
						return err
					}
					n, _ := strconv.Atoi(v)
					switch k {
					case "dim":
						fs.Dim = n
					case "max_length":
						fs.MaxLength = n
					case "max_capacity":
						fs.MaxCapacity = n
					}
				case 8:
					fs.AutoID = g.Bool()
				case 10:
					fs.ElementType = DataType(g.Varint)
				case 12:
					dynamic = g.Bool()
				case 13:
					fs.PartitionKey = g.Bool()
				case 15:
					fs.Nullable = g.Bool()
				}
				return nil
			})
			if err != nil {
				return err
			}
			// The hidden $meta field is the schema's dynamic fields.
			if !dynamic {
				s.Fields = append(s.Fields, fs)
			}
		case 5:
			s.EnableDynamicField = f.Bool()
		}
		return nil
	})
	return s, err
}

// CreateCollection creates a collection. opts may be nil.
func (c *Client) CreateCollection(ctx context.Context, schema Schema, opts *CollectionOptions) error {
	var schemaBuf pw.Encoder
	if err := encodeSchema(&schemaBuf, &schema); err != nil {
		return err
	}
	if opts == nil {
		opts = &CollectionOptions{Consistency: Bounded}
	}
	return c.callStatus(ctx, "CreateCollection", func(e *pw.Encoder) error {
		c.db(e, 2)
		e.String(3, schema.Name)
		e.BytesField(4, schemaBuf.Buf)
		if opts.Shards > 0 {
			e.Uvarint(5, uint64(opts.Shards))
		}
		e.Uvarint(6, uint64(opts.Consistency))
		for _, k := range slices.Sorted(maps.Keys(opts.Properties)) {
			kv(e, 7, k, opts.Properties[k])
		}
		return nil
	})
}

func (c *Client) collectionRequest(collection string) func(e *pw.Encoder) error {
	return func(e *pw.Encoder) error {
		c.db(e, 2)
		e.String(3, collection)
		return nil
	}
}

// DropCollection drops a collection.
func (c *Client) DropCollection(ctx context.Context, collection string) error {
	return c.callStatus(ctx, "DropCollection", c.collectionRequest(collection))
}

// HasCollection reports whether a collection exists.
func (c *Client) HasCollection(ctx context.Context, collection string) (bool, error) {
	var has bool
	err := c.call(ctx, "HasCollection", c.collectionRequest(collection), func(f pw.Field) error {
		if f.Num == 2 {
			has = f.Bool()
		}
		return nil
	})
	return has, err
}

// ListCollections lists the database's collections.
func (c *Client) ListCollections(ctx context.Context) ([]string, error) {
	var names []string
	err := c.call(ctx, "ShowCollections", func(e *pw.Encoder) error {
		c.db(e, 2)
		return nil
	}, func(f pw.Field) error {
		if f.Num == 2 {
			names = append(names, f.String())
		}
		return nil
	})
	return names, err
}

// CollectionInfo describes a collection.
type CollectionInfo struct {
	ID          int64
	Schema      *Schema
	Shards      int32
	Consistency ConsistencyLevel
	Properties  map[string]string
	Created     time.Time
}

// DescribeCollection describes a collection.
func (c *Client) DescribeCollection(ctx context.Context, collection string) (*CollectionInfo, error) {
	info := &CollectionInfo{Properties: map[string]string{}}
	err := c.call(ctx, "DescribeCollection", c.collectionRequest(collection), func(f pw.Field) error {
		switch f.Num {
		case 2:
			s, err := decodeSchema(f.Bytes)
			if err != nil {
				return err
			}
			info.Schema = s
		case 3:
			info.ID = f.Int64()
		case 7:
			info.Created = time.UnixMilli(int64(f.Varint))
		case 8:
			info.Shards = int32(f.Varint)
		case 11:
			info.Consistency = ConsistencyLevel(f.Varint)
		case 13:
			k, v, err := readKV(f.Bytes)
			if err != nil {
				return err
			}
			info.Properties[k] = v
		}
		return nil
	})
	if err == nil && info.Schema == nil {
		info.Schema = &Schema{Name: collection}
	}
	return info, err
}

// Index is a vector or scalar index.
type Index struct {
	// Name is the index's name; empty means Milvus names it after the
	// field.
	Name string
	// Type is the index type, such as AUTOINDEX, HNSW, IVF_FLAT, FLAT,
	// SPARSE_INVERTED_INDEX or INVERTED.
	Type string
	// Metric is a vector index's metric: COSINE, L2, IP, HAMMING, JACCARD
	// or BM25.
	Metric string
	// Params are the index type's parameters, such as M and
	// efConstruction for HNSW.
	Params map[string]any
}

// CreateIndex creates an index on a field. Milvus builds it in the
// background; LoadCollection waits for it.
func (c *Client) CreateIndex(ctx context.Context, collection, field string, index Index) error {
	params := "{}"
	if len(index.Params) > 0 {
		b, err := json.Marshal(index.Params)
		if err != nil {
			return fmt.Errorf("milvus: index params: %w", err)
		}
		params = string(b)
	}
	return c.callStatus(ctx, "CreateIndex", func(e *pw.Encoder) error {
		c.db(e, 2)
		e.String(3, collection)
		e.String(4, field)
		if index.Type != "" {
			kv(e, 5, "index_type", index.Type)
		}
		if index.Metric != "" {
			kv(e, 5, "metric_type", index.Metric)
		}
		kv(e, 5, "params", params)
		if index.Name != "" {
			e.String(6, index.Name)
		}
		return nil
	})
}

// IndexInfo describes an index.
type IndexInfo struct {
	Name        string
	Field       string
	Params      map[string]string
	IndexedRows int64
	TotalRows   int64
	PendingRows int64
	// State is None, Unissued, InProgress, Finished, Failed or Retry.
	State      string
	FailReason string
}

var indexStates = []string{"None", "Unissued", "InProgress", "Finished", "Failed", "Retry"}

// DescribeIndexes describes a collection's indexes, or those on a field
// if field is not empty.
func (c *Client) DescribeIndexes(ctx context.Context, collection, field string) ([]IndexInfo, error) {
	var out []IndexInfo
	err := c.call(ctx, "DescribeIndex", func(e *pw.Encoder) error {
		c.db(e, 2)
		e.String(3, collection)
		if field != "" {
			e.String(4, field)
		}
		return nil
	}, func(f pw.Field) error {
		if f.Num != 2 {
			return nil
		}
		info := IndexInfo{Params: map[string]string{}}
		err := pw.Each(f.Bytes, func(g pw.Field) error {
			switch g.Num {
			case 1:
				info.Name = g.String()
			case 3:
				k, v, err := readKV(g.Bytes)
				if err != nil {
					return err
				}
				info.Params[k] = v
			case 4:
				info.Field = g.String()
			case 5:
				info.IndexedRows = g.Int64()
			case 6:
				info.TotalRows = g.Int64()
			case 7:
				if int(g.Varint) < len(indexStates) {
					info.State = indexStates[g.Varint]
				} else {
					info.State = strconv.FormatUint(g.Varint, 10)
				}
			case 8:
				info.FailReason = g.String()
			case 9:
				info.PendingRows = g.Int64()
			}
			return nil
		})
		out = append(out, info)
		return err
	})
	return out, err
}

// DropIndex drops an index by name, or the index on field.
func (c *Client) DropIndex(ctx context.Context, collection, field, name string) error {
	return c.callStatus(ctx, "DropIndex", func(e *pw.Encoder) error {
		c.db(e, 2)
		e.String(3, collection)
		e.String(4, field)
		if name != "" {
			e.String(5, name)
		}
		return nil
	})
}

// LoadState is whether a collection is loaded for search and query.
type LoadState int32

// Load states.
const (
	LoadStateNotExist LoadState = 0
	NotLoaded         LoadState = 1
	Loading           LoadState = 2
	Loaded            LoadState = 3
)

// LoadState says whether a collection is loaded.
func (c *Client) LoadState(ctx context.Context, collection string) (LoadState, error) {
	var state LoadState
	err := c.call(ctx, "GetLoadState", func(e *pw.Encoder) error {
		e.String(2, collection)
		if c.config.Database != "" {
			e.String(4, c.config.Database)
		}
		return nil
	}, func(f pw.Field) error {
		if f.Num == 2 {
			state = LoadState(f.Varint)
		}
		return nil
	})
	return state, err
}

// LoadCollection loads a collection into memory, which search and query
// need, and waits until it is loaded or ctx ends. Every vector field needs
// an index first.
func (c *Client) LoadCollection(ctx context.Context, collection string) error {
	err := c.callStatus(ctx, "LoadCollection", c.collectionRequest(collection))
	if err != nil {
		return err
	}
	delay := 50 * time.Millisecond
	for {
		state, err := c.LoadState(ctx, collection)
		if err != nil {
			return err
		}
		switch state {
		case Loaded:
			return nil
		case LoadStateNotExist:
			return &Error{Code: 100, Reason: "collection not found: " + collection}
		}
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
		delay = min(delay*2, time.Second)
	}
}

// ReleaseCollection releases a loaded collection from memory.
func (c *Client) ReleaseCollection(ctx context.Context, collection string) error {
	return c.callStatus(ctx, "ReleaseCollection", c.collectionRequest(collection))
}

// Flush seals the collections' growing segments, persisting what was
// written to them.
func (c *Client) Flush(ctx context.Context, collections ...string) error {
	return c.call(ctx, "Flush", func(e *pw.Encoder) error {
		c.db(e, 2)
		for _, name := range collections {
			e.String(3, name)
		}
		return nil
	}, nil)
}

func (c *Client) partitionRequest(collection, partition string) func(e *pw.Encoder) error {
	return func(e *pw.Encoder) error {
		c.db(e, 2)
		e.String(3, collection)
		e.String(4, partition)
		return nil
	}
}

// CreatePartition creates a partition of a collection.
func (c *Client) CreatePartition(ctx context.Context, collection, partition string) error {
	return c.callStatus(ctx, "CreatePartition", c.partitionRequest(collection, partition))
}

// DropPartition drops a partition, which must be released first.
func (c *Client) DropPartition(ctx context.Context, collection, partition string) error {
	return c.callStatus(ctx, "DropPartition", c.partitionRequest(collection, partition))
}

// HasPartition reports whether a partition exists.
func (c *Client) HasPartition(ctx context.Context, collection, partition string) (bool, error) {
	var has bool
	err := c.call(ctx, "HasPartition", c.partitionRequest(collection, partition), func(f pw.Field) error {
		if f.Num == 2 {
			has = f.Bool()
		}
		return nil
	})
	return has, err
}

// CreateDatabase creates a database.
func (c *Client) CreateDatabase(ctx context.Context, name string) error {
	return c.callStatus(ctx, "CreateDatabase", func(e *pw.Encoder) error {
		e.String(2, name)
		return nil
	})
}

// DropDatabase drops a database, which must have no collections.
func (c *Client) DropDatabase(ctx context.Context, name string) error {
	return c.callStatus(ctx, "DropDatabase", func(e *pw.Encoder) error {
		e.String(2, name)
		return nil
	})
}

// ListDatabases lists the databases.
func (c *Client) ListDatabases(ctx context.Context) ([]string, error) {
	var names []string
	err := c.call(ctx, "ListDatabases", nil, func(f pw.Field) error {
		if f.Num == 2 {
			names = append(names, f.String())
		}
		return nil
	})
	return names, err
}
