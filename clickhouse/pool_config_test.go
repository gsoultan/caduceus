// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// TestParsePoolConfig proves the pool's settings are read, and not sent as
// query settings.
func TestParsePoolConfig(t *testing.T) {
	c, err := ParsePoolConfig("clickhouse://default:pw@db:9000/app?pool_max_conns=7&pool_min_conns=2&pool_max_conn_lifetime=2h&pool_max_conn_idle_time=5m&pool_health_check_period=10s&max_execution_time=60")
	if err != nil {
		t.Fatal(err)
	}
	if c.MaxConns != 7 || c.MinConns != 2 || c.MaxConnLifetime != 2*time.Hour || c.MaxConnIdleTime != 5*time.Minute || c.HealthCheckPeriod != 10*time.Second {
		t.Fatalf("%+v", c)
	}
	if len(c.ConnConfig.Settings) != 1 || c.ConnConfig.Settings["max_execution_time"] != "60" {
		t.Fatalf("settings %v", c.ConnConfig.Settings)
	}
	if _, err := ParsePoolConfig("clickhouse://default:secret@db/app?pool_max_conns=0"); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("pool_max_conns=0: err = %v", err)
	}
	if _, err := NewPoolConfig(t.Context(), &PoolConfig{ConnConfig: &Config{}, MaxConns: 1, MinConns: 2}); !errors.Is(err, ErrPoolConfig) {
		t.Fatalf("MinConns past MaxConns: err = %v", err)
	}
}
