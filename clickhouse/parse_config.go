// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ParseConfig parses a connection string:
//
//	clickhouse://user:password@host:9000/database?dial_timeout=5s&secure=true
//
// The parameters are dial_timeout, secure (TLS), skip_verify (TLS without
// verifying the certificate), and anything else, which is a setting sent with
// every query, such as max_execution_time=60. A parameter the driver has no
// use for, such as compress or debug, is ignored rather than sent.
func ParseConfig(connString string) (*Config, error) {
	u, err := url.Parse(connString)
	if err != nil {
		// url.Parse quotes the input, password and all.
		return nil, errors.New("clickhouse: the connection string is not a URL")
	}
	if u.Scheme != "clickhouse" && u.Scheme != "tcp" {
		return nil, fmt.Errorf("clickhouse: the connection string's scheme is %q, not clickhouse", u.Scheme)
	}
	config := &Config{Host: u.Hostname(), Database: strings.TrimPrefix(u.Path, "/")}
	if p := u.Port(); p != "" {
		if config.Port, err = strconv.Atoi(p); err != nil {
			return nil, fmt.Errorf("clickhouse: port %q is not a number", p)
		}
	}
	if config.Host == "" {
		config.Host = "localhost"
	}
	if u.User != nil {
		config.User = u.User.Username()
		config.Password, _ = u.User.Password()
	}
	var secure, skipVerify bool
	for key, values := range u.Query() {
		value := values[len(values)-1]
		switch key {
		case "dial_timeout":
			if config.DialTimeout, err = time.ParseDuration(value); err != nil {
				return nil, fmt.Errorf("clickhouse: dial_timeout %q: %w", value, err)
			}
		case "secure":
			secure = value == "true" || value == "1"
		case "skip_verify":
			skipVerify = value == "true" || value == "1"
		case "username":
			config.User = value
		case "password":
			config.Password = value
		case "database":
			config.Database = value
		case "compress", "debug", "connection_open_strategy", "block_buffer_size",
			"max_compression_buffer", "read_timeout", "client_info_product", "max_open_conns",
			"max_idle_conns", "conn_max_lifetime":
		default:
			if config.Settings == nil {
				config.Settings = map[string]string{}
			}
			config.Settings[key] = value
		}
	}
	if secure {
		config.TLS = &tls.Config{ServerName: config.Host, InsecureSkipVerify: skipVerify, MinVersion: tls.VersionTLS12}
	}
	return config, nil
}
