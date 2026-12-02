// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"crypto/tls"
	"maps"
	"time"
)

// Config is what a connection is opened with. ParseConfig fills one from a
// connection string; a pool parses once and gives each connection a Copy.
type Config struct {
	// Host and Port are the server's address. Port 0 means 9000, or 9440
	// with TLS.
	Host string
	Port int
	// User defaults to "default".
	User string
	// Password is never written into an error.
	Password string
	Database string

	// TLS, if set, encrypts the connection with this configuration;
	// ServerName defaults to Host.
	TLS *tls.Config

	// DialTimeout bounds connecting and the handshake when the context does
	// not. Zero means 15 seconds.
	DialTimeout time.Duration

	// Settings are sent with every query, such as max_execution_time or
	// max_block_size. Values are as SET takes them, unquoted.
	Settings map[string]string

	// Location is the zone a DateTime or DateTime64 with none of its own is
	// read in. Nil means the server's.
	Location *time.Location

	// MaxBlockSize bounds the bytes of one block of a result, which bounds
	// the memory a hostile server can make the driver allocate. Zero means
	// 1 GiB.
	MaxBlockSize int

	// Tracer, if set, is told when each statement Exec, Query and QueryRow
	// run starts and ends.
	Tracer QueryTracer
}

// Copy returns a copy that shares nothing mutable with c.
func (c *Config) Copy() *Config {
	clone := *c
	if c.TLS != nil {
		clone.TLS = c.TLS.Clone()
	}
	clone.Settings = maps.Clone(c.Settings)
	return &clone
}

func (c *Config) port() int {
	switch {
	case c.Port > 0:
		return c.Port
	case c.TLS != nil:
		return 9440
	}
	return 9000
}

func (c *Config) user() string {
	if c.User == "" {
		return "default"
	}
	return c.User
}

func (c *Config) dialTimeout() time.Duration {
	if c.DialTimeout > 0 {
		return c.DialTimeout
	}
	return 15 * time.Second
}

func (c *Config) maxBlockSize() int {
	if c.MaxBlockSize > 0 {
		return c.MaxBlockSize
	}
	return 1 << 30
}
