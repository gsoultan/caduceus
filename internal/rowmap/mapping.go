// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package rowmap

// Mapping is how the columns of a row are matched to a struct's fields.
type Mapping uint8

const (
	// ByPos matches the n-th column to the n-th field.
	ByPos Mapping = iota
	// ByName matches columns to fields by name, and wants a column for every
	// field.
	ByName
	// ByNameLax is ByName that leaves a field without a column alone.
	ByNameLax
)
