// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package hive

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/internal/connpool"
)

// ErrInvalidConnString is a connection string that does not parse. It never
// quotes the string, which may hold a password.
var ErrInvalidConnString = errors.New("hive: invalid connection string")

// Auth is how a binary connection logs in.
type Auth string

const (
	// AuthPlain is SASL PLAIN, which HiveServer2 and the Spark Thrift
	// Server use for NONE, LDAP and CUSTOM authentication. Over HTTP it is
	// basic authentication.
	AuthPlain Auth = "PLAIN"
	// AuthNoSASL is no SASL at all, for servers set to NOSASL.
	AuthNoSASL Auth = "NOSASL"
)

// Config is how to reach HiveServer2 or the Spark Thrift Server.
type Config struct {
	// Address is host:port.
	Address string
	// User and Password log in. With AuthPlain, an empty User is
	// "anonymous", as the JDBC driver has it.
	User     string
	Password string
	// Auth is AuthPlain, the default, or AuthNoSASL.
	Auth Auth
	// HTTP sends calls over HTTP, for servers in http transport mode, to
	// HTTPPath, which is cliservice if empty.
	HTTP     bool
	HTTPPath string
	// Database is the session's database, if not default.
	Database string
	// Settings are hiveconf settings for the session, such as
	// hive.exec.dynamic.partition.mode or spark.sql.shuffle.partitions.
	Settings map[string]string
	// TLS, if set, connects over TLS.
	TLS *tls.Config
	// FetchSize is how many rows a fetch asks for; zero means 10,000.
	FetchSize int
	// MaxMessageSize bounds a reply; zero means 256 MiB.
	MaxMessageSize int64
	// ConnectTimeout bounds a connection's dial and login, if the context
	// has no earlier deadline; zero means thirty seconds.
	ConnectTimeout time.Duration
	// DialContext, if set, opens binary connections.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)
	// Transport, if set, sends HTTP calls.
	Transport http.RoundTripper
	// Limits are the pool's.
	Limits connpool.Limits
}

const (
	defaultFetchSize      = 10000
	defaultMaxMessageSize = 256 << 20
	defaultConnectTimeout = 30 * time.Second
)

// validHost is a host name or address, which never needs escaping.
func validHost(h string) bool {
	if h == "" {
		return false
	}
	for _, r := range h {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '.', r == '-', r == '_', r == ':', r == '%':
		default:
			return false
		}
	}
	return true
}

// ParseConfig parses a connection string:
//
//	hive://user:password@host:10000/database?auth=NOSASL&hive.exec.parallel=true
//
// hives:// is TLS. The options are auth (PLAIN or NOSASL), transport
// (binary or http), http_path, fetch_size, max_message_size,
// connect_timeout, tls (true, or insecure to skip checking the
// certificate) and the pool_* options; any other option is a hiveconf
// setting for the session. The port is 10000, or 10001 over HTTP, if
// left out.
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as hive://", ErrInvalidConnString)
	}
	c := &Config{Auth: AuthPlain}
	switch strings.ToLower(scheme) {
	case "hive", "hive2", "spark":
	case "hives":
		c.TLS = &tls.Config{}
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
	var err error
	if c.Database, err = url.PathUnescape(strings.Trim(path, "/")); err != nil || strings.Contains(c.Database, "/") {
		return nil, fmt.Errorf("%w: the path is the database", ErrInvalidConnString)
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid options", ErrInvalidConnString)
	}
	port := ""
	for key, vs := range values {
		v := vs[len(vs)-1]
		if ok, err := c.Limits.Setting(key, v); ok {
			if err != nil {
				return nil, fmt.Errorf("%w: %v", ErrInvalidConnString, err)
			}
			continue
		}
		switch key {
		case "auth":
			switch Auth(strings.ToUpper(v)) {
			case AuthPlain, "NONE", "LDAP", "CUSTOM":
				c.Auth = AuthPlain
			case AuthNoSASL:
				c.Auth = AuthNoSASL
			default:
				return nil, fmt.Errorf("%w: auth is PLAIN or NOSASL", ErrInvalidConnString)
			}
		case "transport", "transportMode":
			switch strings.ToLower(v) {
			case "binary":
				c.HTTP = false
			case "http":
				c.HTTP = true
			default:
				return nil, fmt.Errorf("%w: transport is binary or http", ErrInvalidConnString)
			}
		case "http_path", "httpPath":
			c.HTTPPath = strings.Trim(v, "/")
		case "fetch_size":
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("%w: invalid fetch_size", ErrInvalidConnString)
			}
			c.FetchSize = n
		case "max_message_size":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("%w: invalid max_message_size", ErrInvalidConnString)
			}
			c.MaxMessageSize = n
		case "connect_timeout":
			d, err := time.ParseDuration(v)
			if err != nil {
				n, err2 := strconv.Atoi(v)
				if err2 != nil {
					return nil, fmt.Errorf("%w: invalid connect_timeout", ErrInvalidConnString)
				}
				d = time.Duration(n) * time.Second
			}
			if d < 0 {
				return nil, fmt.Errorf("%w: invalid connect_timeout", ErrInvalidConnString)
			}
			c.ConnectTimeout = d
		case "tls", "ssl":
			switch v {
			case "insecure":
				if c.TLS == nil {
					c.TLS = &tls.Config{}
				}
				c.TLS.InsecureSkipVerify = true
			case "true", "1":
				if c.TLS == nil {
					c.TLS = &tls.Config{}
				}
			case "false", "0":
				if scheme != "hives" {
					c.TLS = nil
				}
			default:
				return nil, fmt.Errorf("%w: invalid tls", ErrInvalidConnString)
			}
		default:
			if key == "" || strings.ContainsAny(key, " \r\n") {
				return nil, fmt.Errorf("%w: invalid setting name", ErrInvalidConnString)
			}
			if c.Settings == nil {
				c.Settings = map[string]string{}
			}
			c.Settings[key] = v
		}
	}
	host := authority
	if h, p, err := net.SplitHostPort(authority); err == nil {
		host, port = h, p
	} else if strings.HasPrefix(authority, "[") && strings.HasSuffix(authority, "]") {
		host = authority[1 : len(authority)-1]
	}
	if port == "" {
		port = "10000"
		if c.HTTP {
			port = "10001"
		}
	}
	if !validHost(host) {
		return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
	}
	if ip, _, _ := strings.Cut(host, "%"); strings.Contains(host, ":") && net.ParseIP(ip) == nil {
		return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
	}
	if n, err := strconv.Atoi(port); err != nil || n <= 0 || n > 65535 {
		return nil, fmt.Errorf("%w: invalid port", ErrInvalidConnString)
	}
	c.Address = net.JoinHostPort(host, port)
	if c.TLS != nil {
		c.TLS.ServerName = host
	}
	if _, err := c.endpoint(); err != nil {
		return nil, err
	}
	return c, nil
}

// endpoint is the HTTP URL calls go to.
func (c *Config) endpoint() (string, error) {
	host, _, err := net.SplitHostPort(c.Address)
	if err != nil || !validHost(host) {
		return "", fmt.Errorf("%w: invalid address", ErrInvalidConnString)
	}
	scheme := "http"
	if c.TLS != nil {
		scheme = "https"
	}
	p := c.HTTPPath
	if p == "" {
		p = "cliservice"
	}
	u := &url.URL{Scheme: scheme, Host: c.Address, Path: "/" + strings.Trim(p, "/")}
	if _, err := url.Parse(u.String()); err != nil {
		return "", fmt.Errorf("%w: invalid address", ErrInvalidConnString)
	}
	return u.String(), nil
}

func (c *Config) user() string {
	if c.User == "" {
		return "anonymous"
	}
	return c.User
}

func (c *Config) password() string {
	if c.User == "" && c.Password == "" {
		return "anonymous"
	}
	return c.Password
}
