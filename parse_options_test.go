// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"errors"
	"testing"

	"github.com/gsoultan/caduceus/wire"
)

// A connection string written for pgx behind PgBouncer in transaction mode
// turns the statement cache off with statement_cache_capacity=0 or a
// default_query_exec_mode that keeps nothing on the server. caduceus used to
// drop both, keep 64 named statements per connection, and fail with
// "prepared statement does not exist" the first time the pooler lent a
// different server connection.
func TestParseOptions(t *testing.T) {
	tests := []struct {
		name         string
		dsn          string
		statements   int
		descriptions int
	}{
		{"none", "postgres://u@db/app", 0, 0},
		{"capacity zero turns the cache off, as in pgx", "postgres://u@db/app?statement_cache_capacity=0", -1, 0},
		{"capacity", "postgres://u@db/app?statement_cache_capacity=16", 16, 0},
		{"description capacity zero", "postgres://u@db/app?description_cache_capacity=0", 0, -1},
		{"description capacity", "postgres://u@db/app?description_cache_capacity=8", 0, 8},
		{"cache_statement", "postgres://u@db/app?default_query_exec_mode=cache_statement", 0, 0},
		{"cache_describe", "postgres://u@db/app?default_query_exec_mode=cache_describe", -1, 0},
		{"describe_exec", "postgres://u@db/app?default_query_exec_mode=describe_exec", -1, 0},
		{"exec", "postgres://u@db/app?default_query_exec_mode=exec", -1, 0},
		{"simple_protocol", "postgres://u@db/app?default_query_exec_mode=simple_protocol", -1, 0},
		{"keyword form", "host=db user=u statement_cache_capacity=0", -1, 0},
		{"capacity wins over mode", "postgres://u@db/app?default_query_exec_mode=cache_statement&statement_cache_capacity=0", -1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options, err := ParseOptions(tt.dsn)
			if err != nil {
				t.Fatalf("ParseOptions() = %v", err)
			}
			if options.StatementCacheCapacity != tt.statements || options.DescriptionCacheCapacity != tt.descriptions {
				t.Fatalf("ParseOptions() = %+v, want statements %d descriptions %d", options, tt.statements, tt.descriptions)
			}
		})
	}
	for _, bad := range []string{"statement_cache_capacity=x", "statement_cache_capacity=-1",
		"description_cache_capacity=x", "default_query_exec_mode=fast"} {
		if _, err := ParseOptions("postgres://u@db/app?" + bad); !errors.Is(err, wire.ErrInvalidConnString) {
			t.Errorf("%s: err = %v, want ErrInvalidConnString", bad, err)
		}
	}
}

func TestParsePoolConfigReadsOptions(t *testing.T) {
	config, err := ParsePoolConfig("postgres://u@db/app?sslmode=disable&statement_cache_capacity=0")
	if err != nil {
		t.Fatalf("ParsePoolConfig() = %v", err)
	}
	if config.Options.StatementCacheCapacity != -1 {
		t.Fatalf("Options = %+v, want the statement cache off", config.Options)
	}
}

func TestOptionsOverride(t *testing.T) {
	parsed := Options{StatementCacheCapacity: -1, DescriptionCacheCapacity: 8}
	got := Options{StatementCacheCapacity: 32}.over(parsed)
	if got.StatementCacheCapacity != 32 || got.DescriptionCacheCapacity != 8 {
		t.Fatalf("over() = %+v: what the caller set wins, the string fills the rest", got)
	}
}
