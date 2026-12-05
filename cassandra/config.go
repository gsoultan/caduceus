// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Config configures a Session.
type Config struct {
	// Hosts are the contact points, each a host or host:port.
	Hosts []string
	// Port is the port of a host given without one; 0 means 9042.
	Port int
	// Keyspace is the session's keyspace, if any.
	Keyspace string
	// Username and Password log in with PasswordAuthenticator, or any
	// authenticator that takes SASL PLAIN.
	Username, Password string
	// TLS, if set, puts every connection under TLS.
	TLS *tls.Config
	// Consistency is the default consistency level; 0, which would be ANY,
	// means LOCAL_QUORUM unless ConsistencySet says it was meant.
	Consistency    Consistency
	ConsistencySet bool
	// SerialConsistency is the default serial consistency of lightweight
	// transactions; 0 means SERIAL.
	SerialConsistency Consistency
	// PageSize is the default number of rows a page holds; 0 means 5000,
	// and a negative size asks for every row at once.
	PageSize int
	// LocalDC, if set, keeps requests to that datacenter's nodes while any
	// is up.
	LocalDC string
	// ConnsPerHost is the connections opened to each node; 0 means 2.
	ConnsPerHost int
	// MaxRequestsPerConn bounds the requests in flight on a connection; 0
	// means 32768, all the protocol's streams.
	MaxRequestsPerConn int
	// ConnectTimeout bounds dialling and logging in to a node; 0 means 10s.
	ConnectTimeout time.Duration
	// DisableDiscovery keeps the session to the contact points instead of
	// finding the rest of the cluster in system.peers, as when nodes'
	// addresses are not reachable from the client.
	DisableDiscovery bool
	// DisableTokenAware sends requests round-robin instead of to a replica
	// of the partition.
	DisableTokenAware bool
	// DisableShardAware keeps one pool per ScyllaDB node, of ConnsPerHost
	// connections, instead of a connection to each of its shards, each
	// request on the shard that owns its partition.
	DisableShardAware bool
	// Compression is "lz4" to compress frames both ways, or "" for none.
	Compression string
	// Tracer, if set, is told of every request.
	Tracer Tracer
}

// Tracer is told of every request a Session sends.
type Tracer interface {
	// TraceQuery is called when a request ends.
	TraceQuery(host, cql string, elapsed time.Duration, err error)
}

func (c *Config) withDefaults() *Config {
	cc := *c
	if cc.Port == 0 {
		cc.Port = 9042
	}
	if !cc.ConsistencySet && cc.Consistency == 0 {
		cc.Consistency = LocalQuorum
	}
	if cc.SerialConsistency == 0 {
		cc.SerialConsistency = Serial
	}
	if cc.PageSize == 0 {
		cc.PageSize = 5000
	}
	if cc.ConnsPerHost <= 0 {
		cc.ConnsPerHost = 2
	}
	if cc.ConnectTimeout == 0 {
		cc.ConnectTimeout = 10 * time.Second
	}
	return &cc
}

// address is host with the default port if it has none.
func (c *Config) address(host string) string {
	if _, _, err := net.SplitHostPort(host); err == nil {
		return host
	}
	return net.JoinHostPort(strings.Trim(host, "[]"), strconv.Itoa(c.Port))
}

// ParseConfig parses a connection string:
//
//	cassandra://user:password@host1:9042,host2/keyspace?consistency=local_quorum
//
// The schemes cassandra, scylla, scylladb and cql are the same. Its options
// are consistency, serial_consistency, page_size, local_dc,
// conns_per_host, max_requests_per_conn, connect_timeout (a Go duration or
// seconds), discovery (false keeps to the hosts given), token_aware,
// shard_aware, compression (lz4 or none), tls (true, or skip-verify) and
// tls_server_name.
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, errors.New("cassandra: connection string needs a scheme, such as cassandra://")
	}
	switch strings.ToLower(scheme) {
	case "cassandra", "scylla", "scylladb", "cql":
	default:
		return nil, fmt.Errorf("cassandra: unknown scheme %q", scheme)
	}
	rest, query, _ := strings.Cut(rest, "?")
	authority, path, _ := strings.Cut(rest, "/")
	c := &Config{}
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		user, pass, _ := strings.Cut(authority[:at], ":")
		var err error
		if c.Username, err = url.PathUnescape(user); err != nil {
			return nil, fmt.Errorf("cassandra: invalid user: %w", err)
		}
		if c.Password, err = url.PathUnescape(pass); err != nil {
			return nil, fmt.Errorf("cassandra: invalid password: %w", err)
		}
		authority = authority[at+1:]
	}
	for h := range strings.SplitSeq(authority, ",") {
		if h = strings.TrimSpace(h); h != "" {
			c.Hosts = append(c.Hosts, h)
		}
	}
	if len(c.Hosts) == 0 {
		return nil, errors.New("cassandra: connection string names no host")
	}
	if path != "" {
		ks, err := url.PathUnescape(path)
		if err != nil {
			return nil, fmt.Errorf("cassandra: invalid keyspace: %w", err)
		}
		c.Keyspace = ks
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("cassandra: invalid options: %w", err)
	}
	var tlsMode, serverName string
	for key, vs := range values {
		v := vs[len(vs)-1]
		switch strings.ToLower(key) {
		case "consistency":
			if c.Consistency, err = ParseConsistency(v); err != nil {
				return nil, err
			}
			c.ConsistencySet = true
		case "serial_consistency":
			if c.SerialConsistency, err = ParseConsistency(v); err != nil {
				return nil, err
			}
		case "page_size":
			if c.PageSize, err = strconv.Atoi(v); err != nil {
				return nil, fmt.Errorf("cassandra: invalid page_size %q", v)
			}
		case "local_dc":
			c.LocalDC = v
		case "conns_per_host":
			if c.ConnsPerHost, err = strconv.Atoi(v); err != nil || c.ConnsPerHost < 1 {
				return nil, fmt.Errorf("cassandra: invalid conns_per_host %q", v)
			}
		case "max_requests_per_conn":
			if c.MaxRequestsPerConn, err = strconv.Atoi(v); err != nil || c.MaxRequestsPerConn < 1 {
				return nil, fmt.Errorf("cassandra: invalid max_requests_per_conn %q", v)
			}
		case "connect_timeout":
			if c.ConnectTimeout, err = parseDuration(v); err != nil {
				return nil, err
			}
		case "discovery":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return nil, fmt.Errorf("cassandra: invalid discovery %q", v)
			}
			c.DisableDiscovery = !b
		case "token_aware":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return nil, fmt.Errorf("cassandra: invalid token_aware %q", v)
			}
			c.DisableTokenAware = !b
		case "shard_aware":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return nil, fmt.Errorf("cassandra: invalid shard_aware %q", v)
			}
			c.DisableShardAware = !b
		case "compression", "compressor":
			switch strings.ToLower(v) {
			case "lz4":
				c.Compression = "lz4"
			case "", "none", "false":
				c.Compression = ""
			default:
				return nil, fmt.Errorf("cassandra: unsupported compression %q; the driver speaks lz4", v)
			}
		case "tls", "ssl":
			tlsMode = strings.ToLower(v)
		case "tls_server_name":
			serverName = v
		default:
			return nil, fmt.Errorf("cassandra: unknown option %q", key)
		}
	}
	switch tlsMode {
	case "", "false", "0", "disable":
	case "true", "1", "require", "verify-full":
		c.TLS = &tls.Config{ServerName: serverName}
	case "skip-verify", "insecure":
		c.TLS = &tls.Config{ServerName: serverName, InsecureSkipVerify: true}
	default:
		return nil, fmt.Errorf("cassandra: invalid tls %q", tlsMode)
	}
	return c, nil
}

func parseDuration(v string) (time.Duration, error) {
	if n, err := strconv.Atoi(v); err == nil && n >= 0 {
		return time.Duration(n) * time.Second, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("cassandra: invalid duration %q", v)
	}
	return d, nil
}
