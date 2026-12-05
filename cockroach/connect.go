// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cockroach

import (
	"context"
	"database/sql"

	"github.com/gsoultan/caduceus"
	"github.com/gsoultan/caduceus/stdlib"
	"github.com/gsoultan/caduceus/wire"
)

// ParseConfig parses a connection string as wire.ParseConfig does, for
// CockroachDB: unless the string sets max_protocol_version, connections ask
// for protocol 3.0 at once. CockroachDB does not speak 3.2, which a
// connection asks for first by default, and refuses it only by answering in
// another protocol; the connection is then dialled again asking for 3.0. With
// 3.0 from the start, every connection is one dial and one handshake.
//
// Everything else is CockroachDB's PostgreSQL protocol as package caduceus
// speaks it: several hosts, load_balance_hosts=random, TLS with
// sslmode=verify-full, and options=--cluster=name for a cluster that needs
// its name, as CockroachDB Cloud's routing did.
func ParseConfig(connString string) (*wire.Config, error) {
	config, err := wire.ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	if config.MaxProtocolVersion == 0 {
		config.MaxProtocolVersion = wire.Protocol30
	}
	return config, nil
}

// Connect is caduceus.Connect with ParseConfig's configuration.
func Connect(ctx context.Context, connString string, options caduceus.Options) (*caduceus.Conn, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	parsed, err := caduceus.ParseOptions(connString)
	if err != nil {
		return nil, err
	}
	return caduceus.ConnectConfig(ctx, config, merge(options, parsed))
}

// merge returns options with each cache setting it leaves at zero taken from
// parsed, as caduceus.Connect does.
func merge(options, parsed caduceus.Options) caduceus.Options {
	if options.StatementCacheCapacity == 0 {
		options.StatementCacheCapacity = parsed.StatementCacheCapacity
	}
	if options.DescriptionCacheCapacity == 0 {
		options.DescriptionCacheCapacity = parsed.DescriptionCacheCapacity
	}
	return options
}

// ParsePoolConfig is caduceus.ParsePoolConfig with ParseConfig's
// configuration.
func ParsePoolConfig(connString string) (*caduceus.PoolConfig, error) {
	config, err := caduceus.ParsePoolConfig(connString)
	if err != nil {
		return nil, err
	}
	if config.ConnConfig.MaxProtocolVersion == 0 {
		config.ConnConfig.MaxProtocolVersion = wire.Protocol30
	}
	return config, nil
}

// NewPool is caduceus.NewPool with ParsePoolConfig's configuration.
func NewPool(ctx context.Context, connString string) (*caduceus.Pool, error) {
	config, err := ParsePoolConfig(connString)
	if err != nil {
		return nil, err
	}
	return caduceus.NewPoolConfig(ctx, config)
}

// OpenDB opens a *sql.DB on this module's database/sql driver with
// ParseConfig's configuration.
func OpenDB(connString string) (*sql.DB, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	options, err := caduceus.ParseOptions(connString)
	if err != nil {
		return nil, err
	}
	return stdlib.OpenDB(config, options), nil
}
