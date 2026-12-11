// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package intern

import (
	"strconv"
	"strings"
	"testing"
	"unsafe"
)

func TestTableReturnsTheSameString(t *testing.T) {
	var table Table
	a := table.String([]byte("name"))
	b := table.String([]byte("name"))
	if a != "name" || unsafe.StringData(a) != unsafe.StringData(b) {
		t.Fatalf("%q and %q are not one string", a, b)
	}
	if allocs := testing.AllocsPerRun(100, func() { table.String([]byte("name")) }); allocs != 0 {
		t.Fatalf("%v allocations for a string the table holds", allocs)
	}
}

func TestTableStaysBounded(t *testing.T) {
	var table Table
	for i := range 10 * maxEntries {
		if s := table.String([]byte("k" + strconv.Itoa(i))); s != "k"+strconv.Itoa(i) {
			t.Fatal(s)
		}
	}
	if len(table.m) != maxEntries {
		t.Fatalf("%d entries, want %d", len(table.m), maxEntries)
	}
	long := strings.Repeat("x", maxLen+1)
	if table.String([]byte(long)) != long {
		t.Fatal("long string changed")
	}
	if table.String(nil) != "" {
		t.Fatal("empty string changed")
	}
}

func TestTableOwnsItsStrings(t *testing.T) {
	var table Table
	b := []byte("label")
	s := table.String(b)
	copy(b, "XXXXX")
	if s != "label" || table.String([]byte("label")) != "label" {
		t.Fatal("the table's string shares the caller's bytes")
	}
}
