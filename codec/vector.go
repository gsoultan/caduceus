// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/gsoultan/caduceus/internal/numtext"
	"math"
	"strconv"
	"strings"
)

// The pgvector extension's types: vector, halfvec and sparsevec. Their OIDs
// differ from one database to the next, as hstore's do, so they are read and
// written as text, whatever the column's OID, and asked for in text by
// default. A value is checked here before it is sent: pgvector refuses NaN,
// an infinity and an empty vector, and so does the codec, without a round
// trip.
//
// Scanning into a Vector, HalfVector or SparseVector that already has room
// reuses it, so reading a column row after row into the same destination
// allocates nothing once it is big enough.

var (
	errVector = errors.New("caduceus/codec: malformed vector")
	// ErrVectorValue is a vector element pgvector does not store: NaN or an
	// infinity, or a vector with no elements.
	ErrVectorValue = errors.New("caduceus/codec: a vector holds finite values and at least one")
)

// MaxVectorDimensions is the most elements pgvector's vector type stores;
// halfvec stores twice as many, and sparsevec up to a billion dimensions with
// up to this many nonzero ones.
const MaxVectorDimensions = 16000

// Vector is a value of pgvector's vector type, single-precision floats. A
// nil Vector is NULL. Written out it is pgvector's text form, [1,2.5,-3];
// it can be written to a halfvec column as well, whose server rounds each
// element to half precision.
type Vector []float32

// HalfVector is a value of pgvector's halfvec type. Its elements are held as
// float32, which every half-precision value is exactly; the server rounds
// what it is sent to half precision. A nil HalfVector is NULL.
type HalfVector []float32

// SparseVector is a value of pgvector's sparsevec type: Dim dimensions, of
// which those at Indices, zero-based and ascending, hold Values; every other
// one is zero. pgvector's text form counts from one, {1:1.5,3:2}/5; the
// codec converts. A SparseVector with Dim 0 is NULL.
type SparseVector struct {
	Dim     int
	Indices []int32
	Values  []float32
}

// NewSparseVector makes a SparseVector from a dense one, keeping the nonzero
// elements.
func NewSparseVector(dense []float32) SparseVector {
	s := SparseVector{Dim: len(dense)}
	for i, v := range dense {
		if v != 0 {
			s.Indices = append(s.Indices, int32(i))
			s.Values = append(s.Values, v)
		}
	}
	return s
}

// Dense returns the vector with every dimension, zeros included. It returns
// nil for a vector whose indices are out of order or out of range.
func (s SparseVector) Dense() []float32 {
	if s.Dim <= 0 || len(s.Indices) != len(s.Values) {
		return nil
	}
	out := make([]float32, s.Dim)
	for i, index := range s.Indices {
		if index < 0 || int(index) >= s.Dim {
			return nil
		}
		out[index] = s.Values[i]
	}
	return out
}

func (v *Vector) scanColumn(oid uint32, format int16, src []byte) error {
	if src == nil {
		*v = nil
		return nil
	}
	out, err := scanVectorText(oid, format, src, []float32((*v)[:0]), "*codec.Vector")
	*v = out
	return err
}

func (v Vector) encodeColumn(dst []byte, _ uint32) ([]byte, bool, error) {
	if v == nil {
		return dst, true, nil
	}
	out, err := appendVector(dst, v)
	return out, false, err
}

func (v *HalfVector) scanColumn(oid uint32, format int16, src []byte) error {
	if src == nil {
		*v = nil
		return nil
	}
	out, err := scanVectorText(oid, format, src, []float32((*v)[:0]), "*codec.HalfVector")
	*v = out
	return err
}

func (v HalfVector) encodeColumn(dst []byte, _ uint32) ([]byte, bool, error) {
	if v == nil {
		return dst, true, nil
	}
	out, err := appendVector(dst, v)
	return out, false, err
}

func (s *SparseVector) scanColumn(oid uint32, format int16, src []byte) error {
	if src == nil {
		*s = SparseVector{Indices: s.Indices[:0], Values: s.Values[:0]}
		return nil
	}
	if format != 0 {
		return &TypeError{OID: oid, Destination: "*codec.SparseVector"}
	}
	return s.parse(src)
}

func (s SparseVector) encodeColumn(dst []byte, _ uint32) ([]byte, bool, error) {
	if s.Dim == 0 {
		return dst, true, nil
	}
	if s.Dim < 0 || len(s.Indices) != len(s.Values) || len(s.Indices) > MaxVectorDimensions {
		return dst, false, fmt.Errorf("%w: sparsevec of %d dimensions with %d indices and %d values", ErrVectorValue, s.Dim, len(s.Indices), len(s.Values))
	}
	start := len(dst)
	dst = append(dst, '{')
	previous := int32(-1)
	for i, index := range s.Indices {
		value := s.Values[i]
		if index <= previous || int(index) >= s.Dim || !finite(value) {
			return dst[:start], false, fmt.Errorf("%w: sparsevec element %d at index %d of %d", ErrVectorValue, i, index, s.Dim)
		}
		previous = index
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = strconv.AppendInt(dst, int64(index)+1, 10)
		dst = append(dst, ':')
		dst = strconv.AppendFloat(dst, float64(value), 'g', -1, 32)
	}
	dst = append(dst, "}/"...)
	return strconv.AppendInt(dst, int64(s.Dim), 10), false, nil
}

// parse reads pgvector's sparsevec text, {1:1.5,3:2}/5, into s, reusing its
// slices.
func (s *SparseVector) parse(src []byte) error {
	indices, values := s.Indices[:0], s.Values[:0]
	text := string(src)
	slash := strings.LastIndexByte(text, '/')
	if slash < 0 || len(text) < 2 || text[0] != '{' || text[slash-1] != '}' {
		return errVector
	}
	dim, err := strconv.Atoi(strings.TrimSpace(text[slash+1:]))
	if err != nil || dim <= 0 {
		return errVector
	}
	body := strings.TrimSpace(text[1 : slash-1])
	previous := int64(0)
	for body != "" {
		element, rest, _ := strings.Cut(body, ",")
		body = strings.TrimSpace(rest)
		indexText, valueText, ok := strings.Cut(element, ":")
		if !ok {
			return errVector
		}
		index, err := strconv.ParseInt(strings.TrimSpace(indexText), 10, 32)
		if err != nil || index <= previous || index > int64(dim) {
			return errVector
		}
		previous = index
		value, err := strconv.ParseFloat(strings.TrimSpace(valueText), 32)
		if err != nil {
			return errVector
		}
		indices = append(indices, int32(index-1))
		values = append(values, float32(value))
	}
	*s = SparseVector{Dim: dim, Indices: indices, Values: values}
	return nil
}

// scanVectorText reads pgvector's text form of a vector or halfvec, [1,2,3],
// appending the elements to dst.
func scanVectorText(oid uint32, format int16, src []byte, dst []float32, destination string) ([]float32, error) {
	if format != 0 {
		return nil, &TypeError{OID: oid, Destination: destination}
	}
	n := len(src)
	if n < 2 || src[0] != '[' || src[n-1] != ']' {
		return nil, errVector
	}
	body := src[1 : n-1]
	for len(body) > 0 {
		end := 0
		for end < len(body) && body[end] != ',' {
			end++
		}
		value, err := numtext.ParseFloat(bytes.TrimSpace(body[:end]), 32)
		if err != nil {
			return nil, errVector
		}
		dst = append(dst, float32(value))
		if end == len(body) {
			break
		}
		body = body[end+1:]
		if len(body) == 0 {
			return nil, errVector
		}
	}
	return dst, nil
}

// appendVector writes pgvector's text form of a vector or halfvec.
func appendVector(dst []byte, v []float32) ([]byte, error) {
	if len(v) == 0 {
		return dst, fmt.Errorf("%w: an empty vector", ErrVectorValue)
	}
	start := len(dst)
	dst = append(dst, '[')
	for i, f := range v {
		if !finite(f) {
			return dst[:start], fmt.Errorf("%w: element %d is %v", ErrVectorValue, i, f)
		}
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = strconv.AppendFloat(dst, float64(f), 'g', -1, 32)
	}
	return append(dst, ']'), nil
}

func finite(f float32) bool {
	return !math.IsNaN(float64(f)) && !math.IsInf(float64(f), 0)
}
