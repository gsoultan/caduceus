// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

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

// Role is the administrative privilege a session logs on with.
type Role int

const (
	RoleNone Role = iota
	RoleSysDBA
	RoleSysOper
)

// Config is what a connection is opened with.
type Config struct {
	// Host and Port are the listener's address. Port 0 means 1521.
	Host string
	Port int
	// Service is the service name the listener routes to, such as
	// FREEPDB1 or ORCLPDB1. SID names an instance instead, for old setups;
	// set one of the two.
	Service string
	SID     string
	User    string
	// Password is never written into an error.
	Password string
	Role     Role

	// TLS, if set, wraps the connection in TLS (the listener's TCPS port);
	// ServerName defaults to Host.
	TLS *tls.Config

	// DialTimeout bounds connecting and logging on when the context does not.
	// Zero means 15 seconds.
	DialTimeout time.Duration

	// PrefetchRows is how many rows a query fetches in each round trip. Zero
	// means 256.
	PrefetchRows int

	// Program is the program name the server records for the session.
	Program string
}

// Copy returns a copy of the configuration.
func (c *Config) Copy() *Config {
	n := *c
	if c.TLS != nil {
		n.TLS = c.TLS.Clone()
	}
	return &n
}

func (c *Config) address() string {
	port := c.Port
	if port == 0 {
		port = 1521
	}
	return net.JoinHostPort(c.Host, strconv.Itoa(port))
}

// ParseConfig reads a connection URL:
//
//	oracle://user:password@host:1521/service?sid=&role=sysdba&tls=true
//
// The path is the service name. Options: sid, role (sysdba, sysoper),
// tls (true, false, insecure), tls_server_name, connect_timeout (seconds or
// a duration), prefetch_rows, program.
func ParseConfig(connString string) (*Config, error) {
	u, err := url.Parse(connString)
	if err != nil {
		return nil, errors.New("oracle: invalid connection URL")
	}
	switch u.Scheme {
	case "oracle", "ora":
	default:
		return nil, fmt.Errorf("oracle: unknown scheme %q", u.Scheme)
	}
	c := &Config{Host: u.Hostname()}
	if c.Host == "" {
		c.Host = "localhost"
	}
	if p := u.Port(); p != "" {
		if c.Port, err = strconv.Atoi(p); err != nil || c.Port <= 0 || c.Port > 65535 {
			return nil, fmt.Errorf("oracle: invalid port %q", p)
		}
	}
	if u.User != nil {
		c.User = u.User.Username()
		c.Password, _ = u.User.Password()
	}
	c.Service = strings.Trim(u.Path, "/")
	var tlsMode, serverName string
	for k, vs := range u.Query() {
		v := vs[len(vs)-1]
		switch k {
		case "sid":
			c.SID = v
		case "service", "service_name":
			c.Service = v
		case "role":
			switch strings.ToLower(v) {
			case "", "none":
			case "sysdba":
				c.Role = RoleSysDBA
			case "sysoper":
				c.Role = RoleSysOper
			default:
				return nil, fmt.Errorf("oracle: unknown role %q", v)
			}
		case "tls", "ssl":
			tlsMode = strings.ToLower(v)
		case "tls_server_name":
			serverName = v
		case "connect_timeout", "dial_timeout":
			if d, err := time.ParseDuration(v); err == nil {
				c.DialTimeout = d
			} else if n, err := strconv.Atoi(v); err == nil && n >= 0 {
				c.DialTimeout = time.Duration(n) * time.Second
			} else {
				return nil, fmt.Errorf("oracle: invalid %s %q", k, v)
			}
		case "prefetch_rows":
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 {
				return nil, fmt.Errorf("oracle: invalid prefetch_rows %q", v)
			}
			c.PrefetchRows = n
		case "program":
			c.Program = v
		default:
			return nil, fmt.Errorf("oracle: unknown option %q", k)
		}
	}
	switch tlsMode {
	case "", "false", "disable":
	case "true", "require", "verify":
		c.TLS = &tls.Config{ServerName: serverName}
	case "insecure", "skip-verify":
		c.TLS = &tls.Config{ServerName: serverName, InsecureSkipVerify: true}
	default:
		return nil, fmt.Errorf("oracle: invalid tls %q", tlsMode)
	}
	if c.TLS != nil && c.TLS.ServerName == "" {
		c.TLS.ServerName = c.Host
	}
	if c.Service == "" && c.SID == "" {
		return nil, errors.New("oracle: the URL names no service (the path) or sid")
	}
	return c, nil
}

// descriptor builds the connect descriptor sent to the listener.
func (c *Config) descriptor(host string, port int, program string) string {
	proto := "TCP"
	if c.TLS != nil {
		proto = "TCPS"
	}
	data := "(SERVICE_NAME=" + c.Service + ")"
	if c.Service == "" {
		data = "(SID=" + c.SID + ")"
	}
	if c.Role != RoleNone {
		data += "(SERVER=DEDICATED)"
	}
	clientHost, _ := osHostname()
	return fmt.Sprintf("(DESCRIPTION=(ADDRESS=(PROTOCOL=%s)(HOST=%s)(PORT=%d))(CONNECT_DATA=%s(CID=(PROGRAM=%s)(HOST=%s)(USER=%s))))",
		proto, host, port, data, program, clientHost, osUser())
}
