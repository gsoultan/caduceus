// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package intern hands back the same string for the same short bytes, so the
// names a connection reads over and over, the keys of every row's map and
// the labels of every node, are allocated once rather than once a row.
package intern

// Bounds of a Table. Past maxEntries strings, a table stops learning and
// allocates what it has not seen, so a server that sends ever new names
// cannot grow it without end: at most about maxEntries*maxLen bytes of
// strings, 16 KiB, plus the map's own.
const (
	maxLen     = 64
	maxEntries = 256
)

// Table is a bounded set of strings. Its zero value is ready to use. It is
// not safe for concurrent use: one belongs to one connection.
type Table struct {
	m map[string]string
}

// String returns b as a string, the same one each time for bytes the table
// holds.
func (t *Table) String(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	if len(b) > maxLen {
		return string(b)
	}
	// Indexing with string(b) does not allocate.
	if s, ok := t.m[string(b)]; ok {
		return s
	}
	s := string(b)
	if len(t.m) < maxEntries {
		if t.m == nil {
			t.m = make(map[string]string, 16)
		}
		t.m[s] = s
	}
	return s
}
