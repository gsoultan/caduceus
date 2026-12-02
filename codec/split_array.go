// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

// Array is an array column's shape and its elements, undecoded: each in the
// format the array arrived in, binary for a binary array and text for a
// literal, and nil for NULL. Dims is nil for an empty array.
type Array struct {
	Dims     []int
	Elements [][]byte
}

// SplitArray reads an array column, in either format, into its shape and its
// undecoded elements, for a caller with its own rule for the element type.
// Natural decodes an array only of an element type it knows, and gives the
// text of any other; this gives the elements of both.
func SplitArray(format int16, src []byte) (Array, error) {
	var (
		array binaryArray
		err   error
	)
	switch {
	case format == 1:
		array, err = parseArray(src)
	case len(src) == 0:
		return Array{}, errTextArray
	default:
		array, err = parseTextArray(src)
	}
	if err != nil {
		return Array{}, err
	}
	if len(array.elements) == 0 {
		return Array{}, nil
	}
	return Array{Dims: array.dims, Elements: array.elements}, nil
}

// Nest shapes a flat list of decoded elements into nested []any by an array's
// dimensions, as Natural shapes the arrays it decodes.
func Nest(values []any, dims []int) any { return nest(values, dims) }
