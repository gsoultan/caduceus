// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"testing"
	"time"
)

// A DateTimeOffset is sent as datetimeoffset(7) with its own offset, as
// go-mssqldb sends every time.Time. A plain time.Time goes as datetime2(7),
// wall time in Config.Location, which drops the offset: a program moving from
// go-mssqldb stored 03:04:05 for 03:04:05+07:00 in a datetime column, and
// 20:04:05 after the move, with nothing to say so.
func TestBindDateTimeOffset(t *testing.T) {
	at := time.Date(2024, 1, 2, 3, 4, 5, 123456700, time.FixedZone("", 7*3600))
	var b binder
	if err := b.bind([]any{DateTimeOffset(at)}, time.UTC); err != nil {
		t.Fatal(err)
	}
	if string(b.decl) != "@p1 datetimeoffset(7)" {
		t.Errorf("decl %s", b.decl)
	}
	value := b.params[len(b.params)-10:]
	if got := b.params[len(b.params)-13 : len(b.params)-10]; got[0] != typeDateTimeOffN || got[1] != 7 || got[2] != 10 {
		t.Fatalf("type info % x", got)
	}
	col := &Column{kind: kindDateTimeOffset, Scale: 7}
	back, ok := decodeTime(col, value, time.UTC)
	if !ok || !back.Equal(at) {
		t.Fatalf("decoded %v %v, want %v", back, ok, at)
	}
	if _, offset := back.Zone(); offset != 7*3600 {
		t.Errorf("offset %d, want %d", offset, 7*3600)
	}
}

func TestBindDateTimeOffsetPointer(t *testing.T) {
	var b binder
	var nilOffset *DateTimeOffset
	if err := b.bind([]any{nilOffset}, time.UTC); err != nil {
		t.Fatal(err)
	}
	if string(b.decl) != "@p1 nvarchar(4000)" {
		t.Errorf("a nil *DateTimeOffset bound as %s, want NULL", b.decl)
	}
}
