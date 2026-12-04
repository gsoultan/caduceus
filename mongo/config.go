// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"crypto/tls"
	"maps"
	"slices"
	"time"
)

// Config is what a Client connects with. ParseConfig fills one from a
// mongodb:// or mongodb+srv:// connection string.
type Config struct {
	// Hosts are host:port seeds; a replica set's other members are found
	// from them.
	Hosts []string
	// ReplicaSet names the replica set; a member of another one is ignored.
	ReplicaSet string
	// Direct talks to the one host given, whatever it is, rather than
	// discovering the deployment.
	Direct bool
	// LoadBalanced is a deployment behind a load balancer (Atlas serverless
	// and some proxies): every operation goes to the one address, and a
	// cursor or transaction keeps its connection.
	LoadBalanced bool

	// Auth is the login; nil logs in as nobody.
	Auth *Credential

	// TLS, when not nil, is the configuration every connection uses.
	TLS *tls.Config

	// AppName is reported to the server and shows in its logs.
	AppName string
	// Compressors are the compressions offered, in order; caduceus knows
	// "zlib". The server picks the first it knows too.
	Compressors []string
	// ZlibLevel is zlib's level, -1 for its default.
	ZlibLevel int

	// ConnectTimeout bounds opening and logging in a connection. Zero means
	// 30 seconds.
	ConnectTimeout time.Duration
	// SocketTimeout bounds each exchange that the context does not; zero
	// means none.
	SocketTimeout time.Duration
	// ServerSelectionTimeout bounds waiting for a fitting server. Zero
	// means 30 seconds.
	ServerSelectionTimeout time.Duration
	// HeartbeatInterval is how often each server is checked. Zero means 10
	// seconds; it cannot be under 500 milliseconds.
	HeartbeatInterval time.Duration
	// LocalThreshold is how much slower than the fastest a server may be and
	// still be picked. Zero means 15 milliseconds.
	LocalThreshold time.Duration

	// MaxPoolSize bounds the connections to each server. Zero means 100.
	MaxPoolSize int32
	// MinPoolSize connections are kept open to each server.
	MinPoolSize int32
	// MaxConnIdleTime closes a connection idle this long; zero keeps it.
	MaxConnIdleTime time.Duration

	ReadPreference ReadPreference
	ReadConcern    ReadConcern
	WriteConcern   *WriteConcern

	// RetryWrites retries a write once that failed on the network or on a
	// failover; RetryReads the same for a read. Both are on by default, as
	// ParseConfig leaves them.
	RetryWrites bool
	RetryReads  bool

	// SRVServiceName is the service mongodb+srv looks up; "mongodb" when
	// empty. SRVMaxHosts picks at most this many of the hosts SRV names,
	// at random; zero takes them all.
	SRVServiceName string
	SRVMaxHosts    int
	srvHost        string

	// MaxMessageSize bounds a reply, which bounds the memory a server can
	// make a connection allocate. Zero means 48 MB, the server's own limit.
	MaxMessageSize int

	// Tracer, if set, is told when each command starts and ends.
	Tracer CommandTracer
}

// Credential is a login.
type Credential struct {
	// Mechanism is SCRAM-SHA-256, SCRAM-SHA-1, PLAIN or MONGODB-X509; empty
	// lets the server say which SCRAM it has for the user.
	Mechanism string
	// Source is the database the user is defined in: "admin" by default,
	// "$external" for PLAIN and X509.
	Source   string
	Username string
	// Password is never written into an error.
	Password string
	// Properties are the mechanism's own settings.
	Properties map[string]string
}

// Copy returns a copy that shares nothing mutable with c.
func (c *Config) Copy() *Config {
	clone := *c
	clone.Hosts = slices.Clone(c.Hosts)
	clone.Compressors = slices.Clone(c.Compressors)
	if c.TLS != nil {
		clone.TLS = c.TLS.Clone()
	}
	if c.Auth != nil {
		a := *c.Auth
		a.Properties = maps.Clone(c.Auth.Properties)
		clone.Auth = &a
	}
	if c.WriteConcern != nil {
		wc := *c.WriteConcern
		clone.WriteConcern = &wc
	}
	clone.ReadPreference.TagSets = slices.Clone(c.ReadPreference.TagSets)
	return &clone
}

func orDuration(d, fallback time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return fallback
}

func (c *Config) connectTimeout() time.Duration { return orDuration(c.ConnectTimeout, 30*time.Second) }
func (c *Config) selectionTimeout() time.Duration {
	return orDuration(c.ServerSelectionTimeout, 30*time.Second)
}
func (c *Config) heartbeat() time.Duration {
	return max(orDuration(c.HeartbeatInterval, 10*time.Second), 500*time.Millisecond)
}
func (c *Config) localThreshold() time.Duration {
	return orDuration(c.LocalThreshold, 15*time.Millisecond)
}
func (c *Config) maxMessage() int {
	if c.MaxMessageSize > 0 {
		return c.MaxMessageSize
	}
	return 48_000_000
}
func (c *Config) maxPool() int32 {
	if c.MaxPoolSize > 0 {
		return c.MaxPoolSize
	}
	return 100
}
