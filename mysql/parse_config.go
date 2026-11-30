// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ParseConfig parses a connection string in either of two forms:
//
//	mysql://user:password@host:3306/database?tls=required
//	user:password@tcp(host:3306)/database?tls=required
//
// The second is go-sql-driver/mysql's, so a program can switch drivers without
// rewriting its DSN; "unix(/path/to/socket)" names a socket. A port left out
// is 3306.
//
// Parameters: tls (disable, preferred, required, verify-ca, verify-full, and
// go-sql-driver's false, true and skip-verify), timeout (a duration), loc
// (UTC, Local or an IANA zone), collation (an id or a name), multiStatements,
// allowCleartextPasswords, allowPublicKeyRetrieval, clientFoundRows,
// statementCacheCapacity and maxAllowedPacket. go-sql-driver parameters with no
// meaning here, such as parseTime, are accepted and ignored. Any other
// parameter is a session variable, set after logging in.
func ParseConfig(connString string) (*Config, error) {
	config := &Config{Network: "tcp", Address: "127.0.0.1:3306", Params: map[string]string{}}
	var (
		query string
		err   error
	)
	if strings.HasPrefix(connString, "mysql://") || strings.HasPrefix(connString, "mariadb://") {
		query, err = parseURL(config, connString)
	} else {
		query, err = parseDSN(config, connString)
	}
	if err != nil {
		return nil, err
	}
	if err := parseParams(config, query); err != nil {
		return nil, err
	}
	return config, nil
}

func parseURL(config *Config, connString string) (string, error) {
	u, err := url.Parse(connString)
	if err != nil {
		return "", errors.New("mysql: cannot parse the connection URL")
	}
	if u.User != nil {
		config.User = u.User.Username()
		config.Password, _ = u.User.Password()
	}
	if u.Host != "" {
		config.Address = withPort(u.Host)
	}
	config.Database = strings.TrimPrefix(u.Path, "/")
	return u.RawQuery, nil
}

// parseDSN reads [user[:password]@][net[(addr)]]/dbname[?params].
func parseDSN(config *Config, dsn string) (string, error) {
	slash := strings.LastIndexByte(dsn, '/')
	if slash < 0 {
		return "", errors.New("mysql: a DSN needs a / before the database name")
	}
	head, tail := dsn[:slash], dsn[slash+1:]
	if q := strings.IndexByte(tail, '?'); q >= 0 {
		tail, config.Database = tail[q+1:], tail[:q]
	} else {
		config.Database, tail = tail, ""
	}
	if at := strings.LastIndexByte(head, '@'); at >= 0 {
		credentials := head[:at]
		head = head[at+1:]
		user, password, _ := strings.Cut(credentials, ":")
		config.User, config.Password = user, password
	}
	return tail, parseNetwork(config, head)
}

func parseNetwork(config *Config, head string) error {
	if head == "" {
		return nil
	}
	open := strings.IndexByte(head, '(')
	if open < 0 || !strings.HasSuffix(head, ")") {
		config.Network = head
		return nil
	}
	config.Network, config.Address = head[:open], head[open+1:len(head)-1]
	switch config.Network {
	case "tcp", "tcp4", "tcp6":
		config.Address = withPort(config.Address)
	case "unix":
	default:
		return fmt.Errorf("mysql: unknown network %q", config.Network)
	}
	return nil
}

func withPort(host string) string {
	if _, _, err := net.SplitHostPort(host); err == nil {
		return host
	}
	return net.JoinHostPort(strings.Trim(host, "[]"), "3306")
}

func parseParams(config *Config, query string) error {
	values, err := url.ParseQuery(query)
	if err != nil {
		return errors.New("mysql: cannot parse the connection parameters")
	}
	for key, list := range values {
		if err := parseParam(config, key, list[len(list)-1]); err != nil {
			return err
		}
	}
	return nil
}

// ignored are go-sql-driver parameters that mean nothing here: time is always
// parsed, arguments are never interpolated, and the rest are its own knobs.
var ignored = map[string]bool{
	"parseTime": true, "interpolateParams": true, "columnsWithAlias": true,
	"rejectReadOnly": true, "checkConnLiveness": true, "readTimeout": true,
	"writeTimeout": true, "charset": true, "allowNativePasswords": true,
	"allowOldPasswords": true, "maxAllowedPacketSize": true,
}

func parseParam(config *Config, key, value string) error {
	switch key {
	case "tls", "ssl-mode", "sslmode":
		return parseTLSMode(config, value)
	case "timeout":
		return paramDuration(&config.DialTimeout, key, value)
	case "loc":
		return parseLocation(config, value)
	case "collation":
		return parseCollation(config, value)
	case "multiStatements":
		return paramBool(&config.MultiStatements, key, value)
	case "allowCleartextPasswords":
		return paramBool(&config.AllowCleartextPasswords, key, value)
	case "allowPublicKeyRetrieval":
		return paramBool(&config.AllowPublicKeyRetrieval, key, value)
	case "clientFoundRows":
		return paramBool(&config.FoundRows, key, value)
	case "statementCacheCapacity":
		return paramInt(&config.StatementCacheCapacity, key, value)
	case "maxAllowedPacket":
		return paramInt(&config.MaxAllowedPacket, key, value)
	}
	if !ignored[key] {
		config.Params[key] = value
	}
	return nil
}

func parseTLSMode(config *Config, value string) error {
	switch strings.ToLower(value) {
	case "false", "disable", "disabled":
		config.TLSMode = TLSDisabled
	case "preferred", "prefer":
		config.TLSMode = TLSPreferred
	case "skip-verify", "required", "require":
		config.TLSMode = TLSRequired
	case "verify-ca", "verify_ca":
		config.TLSMode = TLSVerifyCA
	case "true", "verify-full", "verify_identity", "verify-identity":
		config.TLSMode = TLSVerifyFull
	default:
		return fmt.Errorf("mysql: unknown tls mode %q", value)
	}
	return nil
}

func paramDuration(dst *time.Duration, key, value string) error {
	d, err := time.ParseDuration(value)
	if err != nil {
		return fmt.Errorf("mysql: %s: %w", key, err)
	}
	*dst = d
	return nil
}

func parseLocation(config *Config, value string) error {
	loc, err := time.LoadLocation(value)
	if err != nil {
		return fmt.Errorf("mysql: loc: %w", err)
	}
	config.Location = loc
	return nil
}

func parseCollation(config *Config, value string) error {
	if id, err := strconv.ParseUint(value, 10, 8); err == nil && id > 0 {
		config.Collation = byte(id)
		return nil
	}
	id, ok := collations[value]
	if !ok {
		return fmt.Errorf("mysql: unknown collation %q; give its id instead", value)
	}
	config.Collation = id
	return nil
}

func paramBool(dst *bool, key, value string) error {
	b, err := strconv.ParseBool(value)
	if err != nil {
		return fmt.Errorf("mysql: %s: %w", key, err)
	}
	*dst = b
	return nil
}

func paramInt(dst *int, key, value string) error {
	n, err := strconv.Atoi(value)
	if err != nil {
		return fmt.Errorf("mysql: %s: %w", key, err)
	}
	*dst = n
	return nil
}
