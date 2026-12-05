// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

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

// ParseConfig parses a connection string:
//
//	clickhouse://user:password@host:9000/database?dial_timeout=5s&secure=true
//
// Several servers are named by a comma between them, as clickhouse-go took
// them: clickhouse://user:password@db1:9000,db2:9000/database. The first is
// Host and Port, the rest Fallbacks, tried in connection_open_strategy's
// order: in_order (the default), round_robin or random.
//
// The parameters are dial_timeout, secure (TLS), skip_verify (TLS without
// verifying the certificate), and anything else, which is a setting sent with
// every query, such as max_execution_time=60. compress=lz4 (or true)
// compresses blocks. A parameter of clickhouse-go's the driver has no use
// for, such as debug, is ignored rather than sent.
func ParseConfig(connString string) (*Config, error) {
	connString, others := splitHosts(connString)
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
	for _, other := range others {
		host, port := other, ""
		if h, p, err := net.SplitHostPort(other); err == nil {
			host, port = h, p
		}
		a := Address{Host: host}
		if port != "" {
			if a.Port, err = strconv.Atoi(port); err != nil {
				return nil, fmt.Errorf("clickhouse: port %q is not a number", port)
			}
		}
		config.Fallbacks = append(config.Fallbacks, a)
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
		case "connection_open_strategy":
			switch value {
			case OpenInOrder, OpenRoundRobin, OpenRandom:
				config.OpenStrategy = value
			default:
				return nil, fmt.Errorf("clickhouse: connection_open_strategy %q is not in_order, round_robin or random", value)
			}
		case "compress":
			switch strings.ToLower(value) {
			case "true", "1", "lz4":
				config.Compress = true
			case "false", "0", "none", "":
				config.Compress = false
			default:
				return nil, fmt.Errorf("clickhouse: compress=%s: the driver compresses with lz4", value)
			}
		case "debug", "block_buffer_size",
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

// splitHosts takes the servers after the first out of a connection string's
// authority, which url.Parse does not read, and returns the string with the
// first alone.
func splitHosts(connString string) (string, []string) {
	start := strings.Index(connString, "://")
	if start < 0 {
		return connString, nil
	}
	start += 3
	end := len(connString)
	if i := strings.IndexAny(connString[start:], "/?#"); i >= 0 {
		end = start + i
	}
	authority := connString[start:end]
	at := strings.LastIndexByte(authority, '@') + 1
	hosts := strings.Split(authority[at:], ",")
	if len(hosts) < 2 {
		return connString, nil
	}
	return connString[:start+at] + hosts[0] + connString[end:], hosts[1:]
}
