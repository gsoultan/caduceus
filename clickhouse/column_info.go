// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"reflect"
	"strings"
)

// Column describes a column of a result.
type Column struct {
	Name string
	// Type is the column's ClickHouse type, such as "Nullable(String)".
	Type    string
	decoder column
}

// DatabaseTypeName is the column's type, such as "UInt64" or
// "LowCardinality(String)".
func (c *Column) DatabaseTypeName() string { return c.Type }

// Nullable reports whether the column may hold NULL.
func (c *Column) Nullable() bool {
	return strings.HasPrefix(c.Type, "Nullable(") || strings.HasPrefix(c.Type, "LowCardinality(Nullable(")
}

// ScanType is the Go type a value of the column is given in, scanned into
// an any.
func (c *Column) ScanType() reflect.Type {
	if c.decoder == nil {
		return typeAny
	}
	return c.decoder.scanType()
}
