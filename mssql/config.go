// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"crypto/tls"
	"time"
)

// DefaultStatementCacheCapacity is how many prepared statements a connection
// keeps on the server when Config does not say.
const DefaultStatementCacheCapacity = 256

// Config is what a connection is opened with. ParseConfig fills one from a
// connection string; a pool parses once and gives each connection a Copy.
type Config struct {
	// Host and Port are the server's address. Port 0 means 1433.
	Host string
	Port int
	User string
	// Password is never written into an error.
	Password string
	Database string
	// AppName is the application name the server records for the session.
	AppName string

	// Encrypt says how much of the connection TLS covers.
	Encrypt Encryption
	// TrustServerCertificate skips verifying the server's certificate, as a
	// self-signed one needs.
	TrustServerCertificate bool
	// TLS, if set, is the configuration TLS uses; ServerName defaults to Host.
	TLS *tls.Config

	// DialTimeout bounds connecting and logging in when the context does not.
	// Zero means 15 seconds.
	DialTimeout time.Duration

	// PacketSize is the TDS packet size asked for, 512 to 32767. Zero means
	// 32767, which saves a packet header and a read for every 4 KiB of a
	// large result; the server may grant less.
	PacketSize int

	// Location is the zone datetime, datetime2 and smalldatetime values, which
	// carry none, are read in, and time.Time arguments for them are written
	// in. Nil means UTC.
	Location *time.Location

	// StatementCacheCapacity is how many prepared statements the connection
	// keeps on the server, least recently used first out. Zero means
	// DefaultStatementCacheCapacity. Negative keeps none: a statement with
	// arguments then runs with sp_executesql every time.
	StatementCacheCapacity int

	// MaxValueSize bounds a value read from the server, a varchar(max) or
	// varbinary(max) above all, which bounds the memory a hostile server can
	// make the driver allocate. Zero means 256 MiB.
	MaxValueSize int

	// Tracer, if set, is told when each statement starts and ends.
	Tracer QueryTracer

	// OnNotice, if set, is given each informational message of a reply:
	// what PRINT writes, RAISERROR below severity 11, and the server's own
	// notes such as "Changed database context". It is called on the
	// goroutine reading the reply and must not use the connection. The
	// messages of the login are not passed on.
	OnNotice func(*Error)
}

// Copy returns a copy that shares nothing mutable with c.
func (c *Config) Copy() *Config {
	clone := *c
	if c.TLS != nil {
		clone.TLS = c.TLS.Clone()
	}
	return &clone
}

func (c *Config) port() int {
	if c.Port > 0 {
		return c.Port
	}
	return 1433
}

func (c *Config) dialTimeout() time.Duration {
	if c.DialTimeout > 0 {
		return c.DialTimeout
	}
	return 15 * time.Second
}

func (c *Config) packetSize() int {
	if c.PacketSize == 0 {
		return 32767
	}
	return min(max(c.PacketSize, 512), 32767)
}

func (c *Config) location() *time.Location {
	if c.Location != nil {
		return c.Location
	}
	return time.UTC
}

func (c *Config) statements() int {
	if c.StatementCacheCapacity == 0 {
		return DefaultStatementCacheCapacity
	}
	return c.StatementCacheCapacity
}

func (c *Config) maxValue() int {
	if c.MaxValueSize > 0 {
		return c.MaxValueSize
	}
	return 256 << 20
}
