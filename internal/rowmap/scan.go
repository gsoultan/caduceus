// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package rowmap

import "reflect"

// Columns names a result's columns.
type Columns interface {
	Len() int
	Name(i int) string
}

// Scanner is a row that scans its columns into destinations, one per column.
type Scanner interface {
	Scan(dest ...any) error
}

// ScanStruct scans row, whose columns are columns, into the struct ptr points
// to, by the layout of its type for those columns, derived once and kept.
func ScanStruct[T any, C Columns](row Scanner, columns C, ptr *T, how Mapping) error {
	v := reflect.ValueOf(ptr).Elem()
	layout := layoutOf(layouts, v.Type(), how, columns)
	if layout.err != nil {
		return layout.err
	}
	dest := make([]any, len(layout.fields))
	for i, index := range layout.fields {
		dest[i] = v.FieldByIndex(index).Addr().Interface()
	}
	return row.Scan(dest...)
}
