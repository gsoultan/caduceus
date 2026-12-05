// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"context"
	"crypto/tls"
	"fmt"
	"maps"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/internal/connpool"
)

// DefaultPort is Bolt's port.
const DefaultPort = "7687"

// DefaultFetchSize is how many records a result asks the server for at a
// time.
const DefaultFetchSize = 1000

// DefaultConnectTimeout bounds dialling and logging in when Config's
// ConnectTimeout is zero and the context sets no earlier deadline.
const DefaultConnectTimeout = 30 * time.Second

// Config is how a connection is opened.
type Config struct {
	// Address is the server's host:port.
	Address string

	// User and Password log in with the basic scheme. With no User, the
	// none scheme is used, for a server with authentication off.
	User     string
	Password string
	// Realm is the basic scheme's realm, empty for the default.
	Realm string
	// BearerToken, if set, logs in with the bearer scheme in place of a
	// user and password, as for single sign-on.
	BearerToken string

	// Database is the database queries run in, empty for the user's home
	// database. A query or transaction can name another.
	Database string

	// TLS, if set, wraps the connection in TLS.
	TLS *tls.Config

	// Routing is the routing context sent at login, the options of a
	// neo4j:// connection string; nil for bolt://. A connection always goes
	// to Address: the server it reaches routes queries to the cluster's
	// leader where it is set up for server-side routing.
	Routing map[string]string

	// ConnectTimeout bounds dialling and logging in. Zero means
	// DefaultConnectTimeout; negative means no bound but the context's.
	ConnectTimeout time.Duration
	// FetchSize is how many records a result asks for at a time. Zero means
	// DefaultFetchSize; negative asks for all at once.
	FetchSize int
	// UserAgent is how the driver names itself at login.
	UserAgent string

	// DialFunc, if set, opens the TCP connection in place of a net.Dialer.
	DialFunc func(ctx context.Context, network, address string) (net.Conn, error)
}

// Copy returns a copy of the configuration.
func (c *Config) Copy() *Config {
	clone := *c
	if c.TLS != nil {
		clone.TLS = c.TLS.Clone()
	}
	clone.Routing = maps.Clone(c.Routing)
	return &clone
}

func (c *Config) fetchSize() int64 {
	switch {
	case c.FetchSize < 0:
		return -1
	case c.FetchSize == 0:
		return DefaultFetchSize
	}
	return int64(c.FetchSize)
}

func (c *Config) userAgent() string {
	if c.UserAgent != "" {
		return c.UserAgent
	}
	return "caduceus-neo4j/1.0"
}

// ParseConfig parses a connection string:
//
//	neo4j://user:password@host:7687/database?connect_timeout=10s
//
// The schemes bolt and neo4j connect in plain text, bolt+s and neo4j+s over
// TLS checking the server's certificate, and bolt+ssc and neo4j+ssc over TLS
// accepting a self-signed one. With neo4j, the options not listed below are
// the routing context. The options are connect_timeout (a Go duration or
// seconds), fetch_size, user_agent, and, read by ParsePoolConfig,
// pool_max_conns, pool_min_conns, pool_max_conn_lifetime,
// pool_max_conn_idle_time and pool_health_check_period.
func ParseConfig(connString string) (*Config, error) {
	c, _, err := parseConfig(connString)
	return c, err
}

func parseConfig(connString string) (*Config, connpool.Limits, error) {
	var limits connpool.Limits
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, limits, fmt.Errorf("%w: it needs a scheme, such as neo4j://", ErrInvalidConnString)
	}
	c := &Config{}
	routing := false
	switch strings.ToLower(scheme) {
	case "bolt":
	case "neo4j":
		routing = true
	case "bolt+s":
		c.TLS = &tls.Config{}
	case "neo4j+s":
		c.TLS, routing = &tls.Config{}, true
	case "bolt+ssc":
		c.TLS = &tls.Config{InsecureSkipVerify: true}
	case "neo4j+ssc":
		c.TLS, routing = &tls.Config{InsecureSkipVerify: true}, true
	default:
		return nil, limits, fmt.Errorf("%w: unknown scheme", ErrInvalidConnString)
	}
	rest, query, _ := strings.Cut(rest, "?")
	rest, _, _ = strings.Cut(rest, "#")
	authority, path, _ := strings.Cut(rest, "/")
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		user, pass, _ := strings.Cut(authority[:at], ":")
		var err error
		if c.User, err = url.PathUnescape(user); err != nil {
			return nil, limits, fmt.Errorf("%w: the user is not escaped properly", ErrInvalidConnString)
		}
		if c.Password, err = url.PathUnescape(pass); err != nil {
			return nil, limits, fmt.Errorf("%w: the password is not escaped properly", ErrInvalidConnString)
		}
		authority = authority[at+1:]
	}
	if authority == "" {
		return nil, limits, fmt.Errorf("%w: it names no host", ErrInvalidConnString)
	}
	host, port, err := net.SplitHostPort(authority)
	if err != nil {
		host, port = strings.Trim(authority, "[]"), DefaultPort
	}
	if host == "" || strings.ContainsAny(host, ",/ ") {
		return nil, limits, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
	}
	if n, err := strconv.Atoi(port); err != nil || n <= 0 || n > 65535 {
		return nil, limits, fmt.Errorf("%w: invalid port", ErrInvalidConnString)
	}
	c.Address = net.JoinHostPort(host, port)
	if c.TLS != nil {
		c.TLS.ServerName = host
	}
	if path != "" {
		if c.Database, err = url.PathUnescape(path); err != nil {
			return nil, limits, fmt.Errorf("%w: invalid database", ErrInvalidConnString)
		}
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, limits, fmt.Errorf("%w: invalid options", ErrInvalidConnString)
	}
	if routing {
		c.Routing = map[string]string{"address": c.Address}
	}
	for key, vs := range values {
		v := vs[len(vs)-1]
		switch key {
		case "connect_timeout":
			if c.ConnectTimeout, err = parseDuration(v); err != nil {
				return nil, limits, fmt.Errorf("%w: invalid connect_timeout", ErrInvalidConnString)
			}
		case "fetch_size":
			if c.FetchSize, err = strconv.Atoi(v); err != nil || c.FetchSize == 0 {
				return nil, limits, fmt.Errorf("%w: invalid fetch_size", ErrInvalidConnString)
			}
		case "user_agent":
			c.UserAgent = v
		default:
			ok, err := limits.Setting(key, v)
			if err != nil {
				return nil, limits, fmt.Errorf("%w: %w", ErrInvalidConnString, err)
			}
			if ok {
				continue
			}
			if !routing {
				return nil, limits, fmt.Errorf("%w: unknown option %q", ErrInvalidConnString, key)
			}
			if key == "address" {
				return nil, limits, fmt.Errorf("%w: the routing context's address is the host's", ErrInvalidConnString)
			}
			c.Routing[key] = v
		}
	}
	return c, limits, nil
}

func parseDuration(v string) (time.Duration, error) {
	if n, err := strconv.Atoi(v); err == nil && n >= 0 {
		return time.Duration(n) * time.Second, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("invalid duration")
	}
	return d, nil
}
