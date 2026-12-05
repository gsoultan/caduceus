// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package milvus

import (
	"cmp"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"slices"

	pw "github.com/gsoultan/caduceus/internal/protowire"
)

// SparseVector is a sparse float vector: the indices of its nonzero
// values, and the values.
type SparseVector struct {
	Indices []uint32
	Values  []float32
}

// Column is the values of one field for a run of rows, which is how Milvus
// moves data both ways. Values is a slice whose type follows Type:
//
//	Bool                         []bool
//	Int8, Int16, Int32           []int32
//	Int64                        []int64
//	Float                        []float32
//	Double                       []float64
//	VarChar                      []string
//	JSON                         [][]byte, each a JSON document
//	Array                        []any, each a slice of the element type
//	FloatVector                  [][]float32
//	BinaryVector                 [][]byte, Dim/8 bytes each
//	Float16Vector, BFloat16Vector [][]byte, 2*Dim bytes each
//	SparseFloatVector            []SparseVector
type Column struct {
	Name string
	Type DataType
	// Dim is a vector column's dimension; writing one, zero means the
	// length of the first vector.
	Dim    int
	Values any
	// Valid, for a nullable field, says which rows are not NULL.
	Valid []bool
	// Dynamic marks the $meta column of dynamic fields.
	Dynamic bool
	// ElementType is an Array column's element type.
	ElementType DataType
}

// Int64Column is an Int64 column.
func Int64Column(name string, v []int64) Column { return Column{Name: name, Type: Int64, Values: v} }

// VarCharColumn is a VarChar column.
func VarCharColumn(name string, v []string) Column {
	return Column{Name: name, Type: VarChar, Values: v}
}

// BoolColumn is a Bool column.
func BoolColumn(name string, v []bool) Column { return Column{Name: name, Type: Bool, Values: v} }

// Int32Column is an Int32 column.
func Int32Column(name string, v []int32) Column { return Column{Name: name, Type: Int32, Values: v} }

// FloatColumn is a Float column.
func FloatColumn(name string, v []float32) Column { return Column{Name: name, Type: Float, Values: v} }

// DoubleColumn is a Double column.
func DoubleColumn(name string, v []float64) Column {
	return Column{Name: name, Type: Double, Values: v}
}

// JSONColumn is a JSON column of encoded documents.
func JSONColumn(name string, v [][]byte) Column { return Column{Name: name, Type: JSON, Values: v} }

// FloatVectorColumn is a FloatVector column.
func FloatVectorColumn(name string, v [][]float32) Column {
	return Column{Name: name, Type: FloatVector, Values: v}
}

// SparseVectorColumn is a SparseFloatVector column.
func SparseVectorColumn(name string, v []SparseVector) Column {
	return Column{Name: name, Type: SparseFloatVector, Values: v}
}

// DynamicColumn carries a collection's dynamic fields, one JSON object a
// row, into a collection with EnableDynamicField.
func DynamicColumn(rows [][]byte) Column {
	return Column{Name: "$meta", Type: JSON, Values: rows, Dynamic: true}
}

// Len is the number of rows in the column.
func (c *Column) Len() int {
	switch v := c.Values.(type) {
	case []bool:
		return len(v)
	case []int32:
		return len(v)
	case []int64:
		return len(v)
	case []float32:
		return len(v)
	case []float64:
		return len(v)
	case []string:
		return len(v)
	case [][]byte:
		return len(v)
	case []any:
		return len(v)
	case [][]float32:
		return len(v)
	case []SparseVector:
		return len(v)
	}
	return 0
}

// Value is row i's value, or nil for NULL.
func (c *Column) Value(i int) any {
	if i < 0 || i >= c.Len() || (len(c.Valid) > i && !c.Valid[i]) {
		return nil
	}
	switch v := c.Values.(type) {
	case []bool:
		return v[i]
	case []int32:
		return v[i]
	case []int64:
		return v[i]
	case []float32:
		return v[i]
	case []float64:
		return v[i]
	case []string:
		return v[i]
	case [][]byte:
		if c.Type == JSON {
			return json.RawMessage(v[i])
		}
		return v[i]
	case []any:
		return v[i]
	case [][]float32:
		return v[i]
	case []SparseVector:
		return v[i]
	}
	return nil
}

func encodeColumn(e *pw.Encoder, c *Column) error {
	var err error
	e.Message(5, func(m *pw.Encoder) {
		m.Uvarint(1, uint64(c.Type))
		m.String(2, c.Name)
		switch c.Type {
		case FloatVector, BinaryVector, Float16Vector, BFloat16Vector, SparseFloatVector:
			m.Message(4, func(v *pw.Encoder) { err = encodeVectors(v, c) })
		case Array:
			m.Message(3, func(s *pw.Encoder) { err = encodeArrays(s, c) })
		default:
			m.Message(3, func(s *pw.Encoder) { err = encodeScalars(s, c.Type, c.Values) })
		}
		m.Bool(6, c.Dynamic)
		m.PackedBools(7, c.Valid)
	})
	if err != nil {
		return fmt.Errorf("milvus: column %s: %w", c.Name, err)
	}
	return nil
}

// elementType is the type an Array element's Go slice holds.
func elementType(v any) DataType {
	switch v.(type) {
	case []bool:
		return Bool
	case []int32:
		return Int32
	case []int64:
		return Int64
	case []float32:
		return Float
	case []float64:
		return Double
	case []string:
		return VarChar
	}
	return 0
}

func encodeArrays(s *pw.Encoder, c *Column) error {
	rows, ok := c.Values.([]any)
	if !ok {
		return fmt.Errorf("an Array column holds []any, not %T", c.Values)
	}
	elem := c.ElementType
	if elem == 0 && len(rows) > 0 {
		elem = elementType(rows[0])
	}
	if elem == 0 {
		return fmt.Errorf("an Array column needs its ElementType")
	}
	var err error
	s.Message(8, func(a *pw.Encoder) {
		for i, row := range rows {
			a.Message(1, func(item *pw.Encoder) {
				if e := encodeScalars(item, elem, row); e != nil && err == nil {
					err = fmt.Errorf("row %d: %w", i, e)
				}
			})
		}
		a.Uvarint(2, uint64(elem))
	})
	return err
}

func encodeScalars(s *pw.Encoder, t DataType, values any) error {
	switch t {
	case Bool:
		v, ok := values.([]bool)
		if !ok {
			return fmt.Errorf("a %s column holds []bool, not %T", t, values)
		}
		s.Message(1, func(a *pw.Encoder) { a.PackedBools(1, v) })
	case Int8, Int16, Int32:
		v, ok := values.([]int32)
		if !ok {
			return fmt.Errorf("a %s column holds []int32, not %T", t, values)
		}
		s.Message(2, func(a *pw.Encoder) {
			wide := make([]int64, len(v))
			for i, x := range v {
				wide[i] = int64(x)
			}
			a.PackedInt64s(1, wide)
		})
	case Int64:
		v, ok := values.([]int64)
		if !ok {
			return fmt.Errorf("a %s column holds []int64, not %T", t, values)
		}
		s.Message(3, func(a *pw.Encoder) { a.PackedInt64s(1, v) })
	case Float:
		v, ok := values.([]float32)
		if !ok {
			return fmt.Errorf("a %s column holds []float32, not %T", t, values)
		}
		s.Message(4, func(a *pw.Encoder) { a.PackedFloats(1, v) })
	case Double:
		v, ok := values.([]float64)
		if !ok {
			return fmt.Errorf("a %s column holds []float64, not %T", t, values)
		}
		s.Message(5, func(a *pw.Encoder) { a.PackedDoubles(1, v) })
	case VarChar:
		v, ok := values.([]string)
		if !ok {
			return fmt.Errorf("a %s column holds []string, not %T", t, values)
		}
		s.Message(6, func(a *pw.Encoder) {
			for _, x := range v {
				a.String(1, x)
			}
		})
	case JSON:
		v, ok := values.([][]byte)
		if !ok {
			return fmt.Errorf("a %s column holds [][]byte, not %T", t, values)
		}
		for i, doc := range v {
			if !json.Valid(doc) {
				return fmt.Errorf("row %d is not valid JSON", i)
			}
		}
		s.Message(9, func(a *pw.Encoder) {
			for _, x := range v {
				a.BytesField(1, x)
			}
		})
	default:
		return fmt.Errorf("writing %s columns is not supported", t)
	}
	return nil
}

func encodeVectors(v *pw.Encoder, c *Column) error {
	switch c.Type {
	case FloatVector:
		rows, ok := c.Values.([][]float32)
		if !ok {
			return fmt.Errorf("a FloatVector column holds [][]float32, not %T", c.Values)
		}
		dim := c.Dim
		if dim == 0 && len(rows) > 0 {
			dim = len(rows[0])
		}
		for i, r := range rows {
			if len(r) != dim {
				return fmt.Errorf("vector %d has %d dimensions, not %d", i, len(r), dim)
			}
		}
		v.Uvarint(1, uint64(dim))
		v.Message(2, func(a *pw.Encoder) {
			flat := make([]float32, 0, dim*len(rows))
			for _, r := range rows {
				flat = append(flat, r...)
			}
			a.PackedFloats(1, flat)
		})
	case BinaryVector, Float16Vector, BFloat16Vector:
		rows, ok := c.Values.([][]byte)
		if !ok {
			return fmt.Errorf("a %s column holds [][]byte, not %T", c.Type, c.Values)
		}
		if c.Dim <= 0 {
			return fmt.Errorf("a %s column needs its Dim", c.Type)
		}
		size := 2 * c.Dim
		if c.Type == BinaryVector {
			size = (c.Dim + 7) / 8
		}
		flat := make([]byte, 0, size*len(rows))
		for i, r := range rows {
			if len(r) != size {
				return fmt.Errorf("vector %d has %d bytes, not %d", i, len(r), size)
			}
			flat = append(flat, r...)
		}
		v.Uvarint(1, uint64(c.Dim))
		v.BytesField(map[DataType]int{BinaryVector: 3, Float16Vector: 4, BFloat16Vector: 5}[c.Type], flat)
	case SparseFloatVector:
		rows, ok := c.Values.([]SparseVector)
		if !ok {
			return fmt.Errorf("a SparseFloatVector column holds []SparseVector, not %T", c.Values)
		}
		var dim int64
		contents := make([][]byte, len(rows))
		for i, r := range rows {
			b, need, err := encodeSparse(r)
			if err != nil {
				return fmt.Errorf("vector %d: %w", i, err)
			}
			contents[i] = b
			dim = max(dim, need)
		}
		v.Uvarint(1, uint64(dim))
		v.Message(6, func(a *pw.Encoder) {
			for _, b := range contents {
				a.BytesField(1, b)
			}
			a.Int64(2, dim)
		})
	}
	return nil
}

// encodeSparse writes a sparse vector as Milvus has it: index and value
// pairs, each a little-endian uint32 and float32, in index order. It
// returns the dimension the vector needs.
func encodeSparse(s SparseVector) ([]byte, int64, error) {
	if len(s.Indices) != len(s.Values) {
		return nil, 0, fmt.Errorf("%d indices for %d values", len(s.Indices), len(s.Values))
	}
	order := make([]int, len(s.Indices))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int { return cmp.Compare(s.Indices[a], s.Indices[b]) })
	b := make([]byte, 0, 8*len(order))
	var dim int64
	for n, i := range order {
		if n > 0 && s.Indices[i] == s.Indices[order[n-1]] {
			return nil, 0, fmt.Errorf("index %d appears twice", s.Indices[i])
		}
		if s.Indices[i] == math.MaxUint32 {
			return nil, 0, fmt.Errorf("index %d is out of range", s.Indices[i])
		}
		b = binary.LittleEndian.AppendUint32(b, s.Indices[i])
		b = binary.LittleEndian.AppendUint32(b, math.Float32bits(s.Values[i]))
		dim = max(dim, int64(s.Indices[i])+1)
	}
	return b, dim, nil
}

func decodeSparse(b []byte) (SparseVector, error) {
	if len(b)%8 != 0 {
		return SparseVector{}, pw.ErrMalformed
	}
	s := SparseVector{Indices: make([]uint32, len(b)/8), Values: make([]float32, len(b)/8)}
	for i := range s.Indices {
		s.Indices[i] = binary.LittleEndian.Uint32(b[8*i:])
		s.Values[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[8*i+4:]))
	}
	return s, nil
}

// decodeColumn reads a schema.FieldData.
func decodeColumn(b []byte) (Column, error) {
	var c Column
	var vectors []byte
	err := pw.Each(b, func(f pw.Field) error {
		switch f.Num {
		case 1:
			c.Type = DataType(f.Varint)
		case 2:
			c.Name = f.String()
		case 3:
			if f.Wire != pw.Bytes {
				return pw.ErrMalformed
			}
			values, elem, err := decodeScalars(f.Bytes, 0)
			if err != nil {
				return err
			}
			c.Values, c.ElementType = values, elem
		case 4:
			if f.Wire != pw.Bytes {
				return pw.ErrMalformed
			}
			vectors = f.Bytes
		case 6:
			c.Dynamic = f.Bool()
		case 7:
			bits, err := f.Uvarints(nil)
			if err != nil {
				return err
			}
			for _, x := range bits {
				c.Valid = append(c.Valid, x != 0)
			}
		}
		return nil
	})
	if err != nil {
		return c, err
	}
	if vectors != nil {
		if err := decodeVectors(vectors, &c); err != nil {
			return c, err
		}
	}
	return c, nil
}

// decodeScalars reads a schema.ScalarField. An Array's elements are
// ScalarFields too, which may not nest further.
func decodeScalars(b []byte, depth int) (values any, elem DataType, err error) {
	if depth > 1 {
		return nil, 0, pw.ErrMalformed
	}
	err = pw.Each(b, func(f pw.Field) error {
		if f.Wire != pw.Bytes {
			return pw.ErrMalformed
		}
		var err error
		switch f.Num {
		case 1:
			var v []bool
			err = pw.Each(f.Bytes, func(g pw.Field) error {
				bits, err := g.Uvarints(nil)
				for _, x := range bits {
					v = append(v, x != 0)
				}
				return err
			})
			values = v
		case 2:
			var v []int32
			err = pw.Each(f.Bytes, func(g pw.Field) error {
				n, err := g.Uvarints(nil)
				for _, x := range n {
					v = append(v, int32(x))
				}
				return err
			})
			values = v
		case 3:
			var v []int64
			err = pw.Each(f.Bytes, func(g pw.Field) error {
				n, err := g.Uvarints(nil)
				for _, x := range n {
					v = append(v, int64(x))
				}
				return err
			})
			values = v
		case 4:
			var v []float32
			err = pw.Each(f.Bytes, func(g pw.Field) error {
				var err error
				v, err = g.Floats(v)
				return err
			})
			values = v
		case 5:
			var v []float64
			err = pw.Each(f.Bytes, func(g pw.Field) error {
				var err error
				v, err = g.Doubles(v)
				return err
			})
			values = v
		case 6:
			var v []string
			err = pw.Each(f.Bytes, func(g pw.Field) error {
				if g.Wire != pw.Bytes {
					return pw.ErrMalformed
				}
				v = append(v, g.String())
				return nil
			})
			values = v
		case 7, 9:
			var v [][]byte
			err = pw.Each(f.Bytes, func(g pw.Field) error {
				if g.Wire != pw.Bytes {
					return pw.ErrMalformed
				}
				v = append(v, append([]byte(nil), g.Bytes...))
				return nil
			})
			values = v
		case 8:
			var v []any
			err = pw.Each(f.Bytes, func(g pw.Field) error {
				switch g.Num {
				case 1:
					if g.Wire != pw.Bytes {
						return pw.ErrMalformed
					}
					item, _, err := decodeScalars(g.Bytes, depth+1)
					if err != nil {
						return err
					}
					v = append(v, item)
				case 2:
					elem = DataType(g.Varint)
				}
				return nil
			})
			values = v
		}
		return err
	})
	return values, elem, err
}

func decodeVectors(b []byte, c *Column) error {
	var flat []float32
	var raw []byte
	var sparse []SparseVector
	kind := 0
	err := pw.Each(b, func(f pw.Field) error {
		switch f.Num {
		case 1:
			if f.Varint > 1<<20 {
				return pw.ErrMalformed
			}
			c.Dim = int(f.Varint)
		case 2:
			if f.Wire != pw.Bytes {
				return pw.ErrMalformed
			}
			kind = 2
			return pw.Each(f.Bytes, func(g pw.Field) error {
				var err error
				flat, err = g.Floats(flat)
				return err
			})
		case 3, 4, 5:
			if f.Wire != pw.Bytes {
				return pw.ErrMalformed
			}
			kind, raw = f.Num, f.Bytes
		case 6:
			if f.Wire != pw.Bytes {
				return pw.ErrMalformed
			}
			kind = 6
			return pw.Each(f.Bytes, func(g pw.Field) error {
				if g.Num != 1 {
					return nil
				}
				if g.Wire != pw.Bytes {
					return pw.ErrMalformed
				}
				s, err := decodeSparse(g.Bytes)
				sparse = append(sparse, s)
				return err
			})
		}
		return nil
	})
	if err != nil {
		return err
	}
	switch kind {
	case 2:
		if c.Dim <= 0 || len(flat)%c.Dim != 0 {
			return fmt.Errorf("%d floats in vectors of %d dimensions: %w", len(flat), c.Dim, pw.ErrMalformed)
		}
		rows := make([][]float32, len(flat)/c.Dim)
		for i := range rows {
			rows[i] = flat[i*c.Dim : (i+1)*c.Dim : (i+1)*c.Dim]
		}
		c.Values = rows
	case 3, 4, 5:
		size := 2 * c.Dim
		if kind == 3 {
			size = (c.Dim + 7) / 8
		}
		if size <= 0 || len(raw)%size != 0 {
			return fmt.Errorf("%d bytes in vectors of %d dimensions: %w", len(raw), c.Dim, pw.ErrMalformed)
		}
		rows := make([][]byte, len(raw)/size)
		for i := range rows {
			rows[i] = append([]byte(nil), raw[i*size:(i+1)*size]...)
		}
		c.Values = rows
	case 6:
		c.Values = sparse
	}
	return nil
}

// ResultSet is rows Milvus returned, column by column.
type ResultSet struct {
	Columns []Column
}

// Len is the number of rows.
func (r *ResultSet) Len() int {
	n := 0
	for i := range r.Columns {
		n = max(n, r.Columns[i].Len())
	}
	return n
}

// Column is the column of a field, or nil.
func (r *ResultSet) Column(name string) *Column {
	for i := range r.Columns {
		if r.Columns[i].Name == name {
			return &r.Columns[i]
		}
	}
	return nil
}

// Row is row i as a map from field name to value. The dynamic fields of
// a row are decoded from $meta into the map alongside the others.
func (r *ResultSet) Row(i int) map[string]any {
	row := make(map[string]any, len(r.Columns))
	for j := range r.Columns {
		c := &r.Columns[j]
		if c.Dynamic {
			if raw, ok := c.Value(i).(json.RawMessage); ok {
				var extra map[string]any
				if json.Unmarshal(raw, &extra) == nil {
					for k, v := range extra {
						if _, taken := row[k]; !taken {
							row[k] = v
						}
					}
				}
			}
			continue
		}
		row[c.Name] = c.Value(i)
	}
	return row
}
