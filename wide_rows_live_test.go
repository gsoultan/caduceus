// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"context"
	"testing"
)

// TestLiveWideRowsShowNothingOnceSettled: a wide result borrows the
// connection's buffer, so rows the caller kept after reading them must not
// show the values of the next query on the connection, which reuses it.
func TestLiveWideRowsShowNothingOnceSettled(t *testing.T) {
	conn := liveConn(t, Options{})
	ctx := context.Background()
	const wide = "SELECT $1::text, 'b', 'c', 'd', 'e', 'f', 'g', 'h'"

	first, err := conn.Query(ctx, wide, "first")
	if err != nil {
		t.Fatal(err)
	}
	if !first.Next() || string(first.RawValues()[0]) != "first" {
		t.Fatalf("first row: %q, %v", first.RawValues(), first.Err())
	}
	first.Close()

	second, err := conn.Query(ctx, wide, "second")
	if err != nil {
		t.Fatal(err)
	}
	if !second.Next() || string(second.RawValues()[0]) != "second" {
		t.Fatalf("second row: %q, %v", second.RawValues(), second.Err())
	}
	if got := first.RawValues(); len(got) != 0 {
		t.Fatalf("closed rows still show %q", got)
	}
	if first.Next() {
		t.Fatal("closed rows advanced")
	}
	second.Close()

	// Read to the end rather than closed.
	third, err := conn.Query(ctx, wide, "third")
	if err != nil {
		t.Fatal(err)
	}
	for third.Next() {
	}
	if _, err := conn.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	fourth, err := conn.Query(ctx, wide, "fourth")
	if err != nil {
		t.Fatal(err)
	}
	if !fourth.Next() {
		t.Fatal(fourth.Err())
	}
	if got := third.RawValues(); len(got) != 0 {
		t.Fatalf("rows read to the end still show %q", got)
	}
	fourth.Close()
}
