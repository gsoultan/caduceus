// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// TestParsePoolConfig proves the pool's settings are read from either form
// of connection string, and are not taken for session variables.
func TestParsePoolConfig(t *testing.T) {
	const pool = "pool_max_conns=7&pool_min_conns=2&pool_max_conn_lifetime=2h&pool_max_conn_idle_time=5m&pool_health_check_period=10s&sql_mode=ANSI"
	for _, s := range []string{
		"mysql://app:pw@db:3306/app?" + pool,
		"app:pw@tcp(db:3306)/app?" + pool,
	} {
		c, err := ParsePoolConfig(s)
		if err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		if c.MaxConns != 7 || c.MinConns != 2 || c.MaxConnLifetime != 2*time.Hour || c.MaxConnIdleTime != 5*time.Minute || c.HealthCheckPeriod != 10*time.Second {
			t.Fatalf("%s: %+v", s, c)
		}
		if len(c.ConnConfig.Params) != 1 || c.ConnConfig.Params["sql_mode"] != "ANSI" {
			t.Fatalf("%s: session variables %v", s, c.ConnConfig.Params)
		}
	}
	if _, err := ParsePoolConfig("mysql://app:secret@db/app?pool_max_conns=0"); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("pool_max_conns=0: err = %v", err)
	}
	if _, err := NewPoolConfig(t.Context(), &PoolConfig{ConnConfig: &Config{}, MaxConns: 1, MinConns: 2}); !errors.Is(err, ErrPoolConfig) {
		t.Fatalf("MinConns past MaxConns: err = %v", err)
	}
	if _, err := NewPoolConfig(t.Context(), &PoolConfig{}); !errors.Is(err, ErrPoolConfig) {
		t.Fatalf("no ConnConfig: err = %v", err)
	}
}
