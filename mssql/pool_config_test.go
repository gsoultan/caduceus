// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// TestParsePoolConfig proves the pool's settings are read from either form
// of connection string, and kept out of the connection's.
func TestParsePoolConfig(t *testing.T) {
	for _, s := range []string{
		"sqlserver://sa:pw@db:1433?database=app&pool_max_conns=7&pool_min_conns=2&pool_max_conn_lifetime=2h&pool_max_conn_idle_time=5m&pool_health_check_period=10s",
		"server=db,1433;user id=sa;password=pw;database=app;pool_max_conns=7;pool_min_conns=2;pool_max_conn_lifetime=2h;pool_max_conn_idle_time=5m;pool_health_check_period=10s",
	} {
		c, err := ParsePoolConfig(s)
		if err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		if c.MaxConns != 7 || c.MinConns != 2 || c.MaxConnLifetime != 2*time.Hour || c.MaxConnIdleTime != 5*time.Minute || c.HealthCheckPeriod != 10*time.Second {
			t.Fatalf("%s: %+v", s, c)
		}
		if c.ConnConfig.Host != "db" || c.ConnConfig.Database != "app" || c.ConnConfig.Password != "pw" {
			t.Fatalf("%s: conn config %+v", s, c.ConnConfig)
		}
	}
	if _, err := ParsePoolConfig("server=db;password=secret;pool_max_conns=0"); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("pool_max_conns=0: err = %v", err)
	}
	if _, err := ParseConfig("server=db;pool_max_conns=3"); err == nil {
		t.Fatal("ParseConfig took a pool setting")
	}
	if _, err := NewPoolConfig(t.Context(), &PoolConfig{ConnConfig: &Config{}, MaxConns: 1, MinConns: 2}); !errors.Is(err, ErrPoolConfig) {
		t.Fatalf("MinConns past MaxConns: err = %v", err)
	}
	if _, err := NewPoolConfig(t.Context(), &PoolConfig{}); !errors.Is(err, ErrPoolConfig) {
		t.Fatalf("no ConnConfig: err = %v", err)
	}
}
