// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"reflect"
	"slices"
)

// The serialization versions of a Dynamic column's prefix.
const (
	dynamicV1 = 1
	dynamicV2 = 2
)

// maxDynamicTypes bounds the types a Dynamic column's prefix may name.
const maxDynamicTypes = 1 << 10

// sharedVariant is the name of the variant that holds the values of the
// types past a Dynamic column's limit, each with its type.
const sharedVariant = "SharedVariant"

// dynamicColumn is a Dynamic column. Its prefix names the types its values
// hold, which can differ from block to block; its data is then a Variant
// of those types and the SharedVariant, in the order of their names.
type dynamicColumn struct {
	variantColumn
	// names are the types of the last block, whose decoders the next block
	// of the same types reuses.
	names []string
}

func (col *dynamicColumn) prefix(c *Conn) error {
	version, err := c.uint64()
	if err != nil {
		return err
	}
	switch version {
	case dynamicV1:
		if _, err := c.uvarint(); err != nil { // max_dynamic_types
			return err
		}
	case dynamicV2:
	default:
		return c.fail(fmt.Errorf("clickhouse: Dynamic serialization version %d: %w", version, ErrMalformed))
	}
	n, err := c.count(maxDynamicTypes)
	if err != nil {
		return err
	}
	names := make([]string, 0, n+1)
	for range n {
		name, err := c.string()
		if err != nil {
			return err
		}
		names = append(names, name)
	}
	names = append(names, sharedVariant)
	slices.Sort(names)
	if !slices.Equal(names, col.names) {
		elems := make([]column, len(names))
		for i, name := range names {
			if name == sharedVariant {
				elems[i] = &sharedVariantColumn{zones: c}
				continue
			}
			t, err := parseType(name)
			if err != nil {
				return c.fail(err)
			}
			if elems[i], err = newColumn(c, t); err != nil {
				return c.fail(err)
			}
		}
		col.elems, col.names = elems, names
	}
	return col.variantColumn.prefix(c)
}

func (col *dynamicColumn) scanType() reflect.Type { return typeAny }

// sharedVariantColumn is the SharedVariant of a Dynamic column: a String
// column whose every value is its type, in the binary encoding of types,
// then the value, as RowBinary writes it.
type sharedVariantColumn struct {
	stringColumn
	zones *Conn
}

func (col *sharedVariantColumn) value(b []byte, i int) any {
	v, err := decodeShared(col.zones, col.stringColumn.bytes(b, i))
	if err != nil {
		return err
	}
	return v
}

func (col *sharedVariantColumn) scan(b []byte, i int, dest any) (bool, error) {
	v, err := decodeShared(col.zones, col.stringColumn.bytes(b, i))
	if err != nil {
		return true, err
	}
	return true, assign(dest, v)
}

func (col *sharedVariantColumn) scanType() reflect.Type { return typeAny }
