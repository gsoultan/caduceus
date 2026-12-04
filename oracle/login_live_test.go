// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"context"
	"os"
	"testing"
	"time"
)

func liveURL(t *testing.T) string {
	u := os.Getenv("ORACLE_URL")
	if u == "" {
		t.Skip("ORACLE_URL is not set")
	}
	return u
}

func liveConn(t *testing.T) *Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := Connect(ctx, liveURL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(context.Background()) })
	return c
}

func TestLiveLogon(t *testing.T) {
	c := liveConn(t)
	if err := c.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
	sid, serial := c.SessionID()
	t.Logf("server %s, session %d,%d", c.ServerVersion(), sid, serial)
}

func TestLiveSelectDual(t *testing.T) {
	c := liveConn(t)
	ctx := context.Background()
	var n int
	var s string
	if err := c.QueryRow(ctx, "SELECT 1, 'hello' FROM DUAL").Scan(&n, &s); err != nil {
		t.Fatal(err)
	}
	if n != 1 || s != "hello" {
		t.Fatalf("got %d %q", n, s)
	}
	rows, err := c.Query(ctx, "SELECT LEVEL, 'row ' || LEVEL FROM DUAL CONNECT BY LEVEL <= 1000")
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for rows.Next() {
		var i int
		var txt string
		if err := rows.Scan(&i, &txt); err != nil {
			t.Fatal(err)
		}
		count++
		if i != count {
			t.Fatalf("row %d: %d %q", count, i, txt)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 1000 {
		t.Fatalf("%d rows", count)
	}
}
