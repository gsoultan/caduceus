// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"crypto/tls"
	"maps"
	"time"
)

// DefaultStatementCacheCapacity is how many prepared statements a connection
// keeps on the server when Config does not say.
const DefaultStatementCacheCapacity = 256

// Config is what a connection is opened with. ParseConfig fills one from a
// connection string; a pool parses once and gives each connection a Copy.
type Config struct {
	// Network is "tcp" or "unix".
	Network string
	// Address is host:port for tcp and a socket path for unix.
	Address string
	User    string
	// Password is never written into an error.
	Password string
	Database string

	// TLS is the configuration used when TLSMode asks for TLS. Nil, with a mode
	// that wants TLS, means one that verifies the server against the system
	// roots under the host's name.
	TLS     *tls.Config
	TLSMode TLSMode

	// DialTimeout bounds connecting and logging in when the context does not.
	// Zero means 10 seconds.
	DialTimeout time.Duration

	// Location is the zone DATETIME and TIMESTAMP values are read in and
	// time.Time arguments are written in. Nil means UTC.
	Location *time.Location

	// Collation is the connection's collation id. Zero means utf8mb4_general_ci.
	Collation byte

	// Params are session variables set once after logging in, in one
	// statement, such as {"sql_mode": "'ANSI_QUOTES'"}. A value is written as
	// given, so a string needs its quotes.
	Params map[string]string

	// MultiStatements lets one Exec or Query without arguments carry several
	// statements separated by semicolons. It is off by default: an injected
	// "; DROP TABLE" is then an error rather than a second statement.
	MultiStatements bool

	// AllowCleartextPasswords permits the mysql_clear_password plugin, which
	// sends the password as it is. It is refused without TLS regardless.
	AllowCleartextPasswords bool

	// AllowPublicKeyRetrieval lets caching_sha2_password, on a connection
	// without TLS, ask the server for its RSA key to encrypt the password
	// with. The key is not verified, so this trusts the network. Without it, a
	// full login over plain TCP needs ServerPublicKey.
	AllowPublicKeyRetrieval bool

	// ServerPublicKey is the server's RSA key in PEM, for caching_sha2_password
	// and sha256_password over plain TCP without asking for it.
	ServerPublicKey []byte

	// FoundRows makes an UPDATE report the rows it matched rather than the
	// rows it changed.
	FoundRows bool

	// StatementCacheCapacity is how many prepared statements the connection
	// keeps on the server, least recently used first out. Zero means
	// DefaultStatementCacheCapacity. Negative keeps none: a statement with
	// arguments is then prepared, run and closed every time, as behind a
	// pooler that may hand each statement to another server connection.
	StatementCacheCapacity int

	// MaxAllowedPacket is the largest packet the connection will read or
	// write, which bounds the memory an adversarial server can make it
	// allocate. Zero means 64 MiB.
	MaxAllowedPacket int

	// Tracer, if set, is told when each statement starts and ends.
	Tracer QueryTracer
}

// Copy returns a copy that shares nothing mutable with c.
func (c *Config) Copy() *Config {
	clone := *c
	if c.TLS != nil {
		clone.TLS = c.TLS.Clone()
	}
	clone.Params = maps.Clone(c.Params)
	return &clone
}

func (c *Config) dialTimeout() time.Duration {
	if c.DialTimeout > 0 {
		return c.DialTimeout
	}
	return 10 * time.Second
}

func (c *Config) location() *time.Location {
	if c.Location != nil {
		return c.Location
	}
	return time.UTC
}

func (c *Config) collation() byte {
	if c.Collation != 0 {
		return c.Collation
	}
	return defaultCollation
}

func (c *Config) statements() int {
	if c.StatementCacheCapacity == 0 {
		return DefaultStatementCacheCapacity
	}
	return c.StatementCacheCapacity
}

func (c *Config) maxPacket() int {
	if c.MaxAllowedPacket > 0 {
		return c.MaxAllowedPacket
	}
	return 64 << 20
}
