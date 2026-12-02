// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"errors"
	"os"
	"testing"
	"time"
)

// DISCARD ALL as ResetQuery, with the statement cache left on as it is by
// default, failed the next caller's cached statement with 26000: the server
// had dropped it, and the cache still named it. The connection now forgets
// its statements after a reset that drops them.
func TestLivePoolDiscardAllWithTheCacheOn(t *testing.T) {
	pool := livePool(t, "", func(c *PoolConfig) {
		c.MaxConns = 1
		c.ResetQuery = "DISCARD ALL"
	})
	ctx := t.Context()
	for i := range 5 {
		var n int64
		if err := pool.QueryRow(ctx, "SELECT $1::int8", int64(i)).Scan(&n); err != nil || n != int64(i) {
			t.Fatalf("round %d: %d, %v", i, n, err)
		}
	}
}

// A negative ResetTimeout was read as zero, under which every reset timed
// out at once: no connection was ever used twice, though nothing said so.
func TestPoolRefusesANegativeResetTimeout(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://u@127.0.0.1:1/db"
	}
	config, err := ParsePoolConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.ResetTimeout = -time.Second
	if _, err := NewPoolConfig(t.Context(), config); !errors.Is(err, ErrPoolConfig) {
		t.Fatalf("NewPoolConfig = %v, want ErrPoolConfig", err)
	}
}

func TestDropsStatements(t *testing.T) {
	for query, want := range map[string]bool{
		"DISCARD ALL": true, "discard  all": true, "RESET ALL; DISCARD ALL": true,
		"DEALLOCATE ALL": true, "deallocate prepare all": true,
		"RESET ALL": false, "DISCARD TEMP": false, "": false,
	} {
		if got := dropsStatements(query); got != want {
			t.Errorf("dropsStatements(%q) = %v", query, got)
		}
	}
}
