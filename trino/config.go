// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ErrInvalidConnString is a connection string that does not parse. It never
// quotes the string, which may hold a password.
var ErrInvalidConnString = errors.New("trino: invalid connection string")

// Config is how a Client reaches the coordinator.
type Config struct {
	// URL is the coordinator's base URL, such as https://trino:8443.
	URL string
	// User is who queries run as; Trino requires one.
	User string
	// Password, if set, logs in with HTTP basic authentication, which
	// Trino accepts only over HTTPS.
	Password string
	// AccessToken, if set, is sent as a bearer token, as for OAuth 2 or a
	// JWT, in place of a password.
	AccessToken string

	// Catalog and Schema are where unqualified names resolve.
	Catalog string
	Schema  string
	// Source names the client in the coordinator's query list.
	Source string
	// ClientTags tag every query, for resource groups.
	ClientTags []string
	// Session are session properties, such as query_max_run_time.
	Session map[string]string
	// TimeZone is the session's time zone, an IANA name.
	TimeZone string

	// Presto speaks the protocol with X-Presto- headers, for PrestoDB,
	// rather than Trino's X-Trino-.
	Presto bool

	// TLS is the TLS configuration for an https URL.
	TLS *tls.Config
	// Transport, if set, carries the requests in place of the client's
	// own.
	Transport http.RoundTripper
	// PollTimeout bounds each request that fetches results; zero means a
	// minute. A query runs as long as its context lets it.
	PollTimeout time.Duration
	// MaxResponseSize bounds one response; zero means 64 MiB.
	MaxResponseSize int64
}

// Copy returns a copy of the configuration.
func (c *Config) Copy() *Config {
	clone := *c
	clone.Session = maps.Clone(c.Session)
	clone.ClientTags = append([]string(nil), c.ClientTags...)
	if c.TLS != nil {
		clone.TLS = c.TLS.Clone()
	}
	return &clone
}

// ParseConfig parses a connection string:
//
//	trino://user:password@host:8443/catalog/schema?source=app&session=query_max_run_time:1h
//
// trino:// connects over HTTPS, with the default port 443, unless the
// option ssl=false, or the scheme http, says otherwise (the port is then 8080
// by default). presto:// is the same for PrestoDB. The options are ssl
// (false, or insecure to skip checking the certificate), source,
// client_tags (separated by commas), session (name:value pairs separated by
// commas), time_zone, access_token and poll_timeout.
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as trino://", ErrInvalidConnString)
	}
	c := &Config{}
	secure := true
	switch strings.ToLower(scheme) {
	case "trino":
	case "presto":
		c.Presto = true
	case "http":
		secure = false
	case "https":
	default:
		return nil, fmt.Errorf("%w: unknown scheme", ErrInvalidConnString)
	}
	rest, query, _ := strings.Cut(rest, "?")
	authority, path, _ := strings.Cut(rest, "/")
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		user, pass, _ := strings.Cut(authority[:at], ":")
		var err error
		if c.User, err = url.PathUnescape(user); err != nil {
			return nil, fmt.Errorf("%w: the user is not escaped properly", ErrInvalidConnString)
		}
		if c.Password, err = url.PathUnescape(pass); err != nil {
			return nil, fmt.Errorf("%w: the password is not escaped properly", ErrInvalidConnString)
		}
		authority = authority[at+1:]
	}
	if authority == "" || strings.ContainsAny(authority, ", ") {
		return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
	}
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) > 2 {
		return nil, fmt.Errorf("%w: the path is /catalog/schema", ErrInvalidConnString)
	}
	if parts[0] != "" {
		c.Catalog, _ = url.PathUnescape(parts[0])
	}
	if len(parts) == 2 {
		c.Schema, _ = url.PathUnescape(parts[1])
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid options", ErrInvalidConnString)
	}
	for key, vs := range values {
		v := vs[len(vs)-1]
		switch key {
		case "ssl":
			switch v {
			case "true", "1":
				secure = true
			case "false", "0":
				secure = false
			case "insecure":
				secure = true
				c.TLS = &tls.Config{InsecureSkipVerify: true}
			default:
				return nil, fmt.Errorf("%w: invalid ssl", ErrInvalidConnString)
			}
		case "source":
			c.Source = v
		case "client_tags":
			c.ClientTags = strings.Split(v, ",")
		case "session":
			c.Session = map[string]string{}
			for pair := range strings.SplitSeq(v, ",") {
				name, value, ok := strings.Cut(pair, ":")
				if !ok || name == "" {
					return nil, fmt.Errorf("%w: a session property is name:value", ErrInvalidConnString)
				}
				c.Session[name] = value
			}
		case "time_zone":
			c.TimeZone = v
		case "access_token":
			c.AccessToken = v
		case "poll_timeout":
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				return nil, fmt.Errorf("%w: invalid poll_timeout", ErrInvalidConnString)
			}
			c.PollTimeout = d
		default:
			return nil, fmt.Errorf("%w: unknown option %q", ErrInvalidConnString, key)
		}
	}
	host, port, err := net.SplitHostPort(authority)
	if err != nil {
		host, port = strings.Trim(authority, "[]"), "8080"
		if secure {
			port = "443"
		}
	}
	if n, err := strconv.Atoi(port); err != nil || n <= 0 || n > 65535 || host == "" {
		return nil, fmt.Errorf("%w: invalid host or port", ErrInvalidConnString)
	}
	s := "http"
	if secure {
		s = "https"
	}
	c.URL = s + "://" + net.JoinHostPort(host, port)
	return c, nil
}
