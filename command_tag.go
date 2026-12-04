// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"math"
	"strings"
)

// CommandTag is what the server says a statement did, such as "INSERT 0 3",
// "UPDATE 2" or "CREATE TABLE".
type CommandTag string

// String returns the tag as the server sent it.
func (t CommandTag) String() string { return string(t) }

// RowsAffected returns the number of rows the statement inserted, updated,
// deleted, selected, copied, moved or fetched: the integer the tag ends with.
// A tag that ends with none, as a CREATE TABLE's does, or with one too large
// for an int64, has 0.
func (t CommandTag) RowsAffected() int64 {
	// Parsed by hand: strconv would allocate an error for every tag that ends
	// with a word, such as COMMIT, and RowsAffected is asked of each.
	last := string(t[strings.LastIndexByte(string(t), ' ')+1:])
	if last == "" || len(last) > 19 {
		return 0
	}
	var n uint64
	for i := 0; i < len(last); i++ {
		c := last[i]
		if c < '0' || c > '9' {
			return 0
		}
		n = n*10 + uint64(c-'0')
	}
	if n > math.MaxInt64 {
		return 0
	}
	return int64(n)
}

// Insert reports whether the tag is an INSERT's.
func (t CommandTag) Insert() bool { return strings.HasPrefix(string(t), "INSERT") }

// Update reports whether the tag is an UPDATE's.
func (t CommandTag) Update() bool { return strings.HasPrefix(string(t), "UPDATE") }

// Delete reports whether the tag is a DELETE's.
func (t CommandTag) Delete() bool { return strings.HasPrefix(string(t), "DELETE") }

// Select reports whether the tag is a SELECT's.
func (t CommandTag) Select() bool { return strings.HasPrefix(string(t), "SELECT") }
