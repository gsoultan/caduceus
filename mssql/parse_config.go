// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ParseConfig parses a connection string in either of two forms:
//
//	sqlserver://user:password@host:1433?database=shop&encrypt=true
//	server=host,1433;user id=user;password=password;database=shop
//
// The first is go-mssqldb's URL, the second the ADO.NET form, so a program can
// switch drivers without rewriting its configuration.
//
// Settings, by either name where two are given: database (initial catalog),
// encrypt (disable, false, true; false encrypts the login alone),
// TrustServerCertificate, app name, connection timeout or dial timeout (in
// seconds), packet size, statementCacheCapacity and maxValueSize.
func ParseConfig(connString string) (*Config, error) {
	return parseConfig(connString, nil)
}

// other reads a setting the connection does not know, such as a pool's,
// reporting whether it did.
type other func(key, value string) (bool, error)

func parseConfig(connString string, more other) (*Config, error) {
	config := &Config{Host: "localhost"}
	var err error
	if strings.HasPrefix(connString, "sqlserver://") || strings.HasPrefix(connString, "mssql://") {
		err = parseURL(config, connString, more)
	} else {
		err = parseADO(config, connString, more)
	}
	if err != nil {
		return nil, err
	}
	return config, nil
}

func parseURL(config *Config, connString string, more other) error {
	u, err := url.Parse(connString)
	if err != nil {
		return errors.New("mssql: cannot parse the connection URL")
	}
	if u.User != nil {
		config.User = u.User.Username()
		config.Password, _ = u.User.Password()
	}
	if host := u.Hostname(); host != "" {
		config.Host = host
	}
	if port := u.Port(); port != "" {
		if config.Port, err = strconv.Atoi(port); err != nil {
			return errors.New("mssql: the port is not a number")
		}
	}
	if instance := strings.Trim(u.Path, "/"); instance != "" {
		return fmt.Errorf("mssql: named instance %q: give the instance's port instead", instance)
	}
	values, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return errors.New("mssql: cannot parse the connection parameters")
	}
	for key, list := range values {
		if err := setting(config, key, list[len(list)-1], more); err != nil {
			return err
		}
	}
	return nil
}

func parseADO(config *Config, connString string, more other) error {
	for part := range strings.SplitSeq(connString, ";") {
		key, value, ok := strings.Cut(part, "=")
		if !ok {
			if strings.TrimSpace(part) == "" {
				continue
			}
			return errors.New("mssql: a connection string setting has no =")
		}
		if err := setting(config, strings.TrimSpace(key), strings.TrimSpace(value), more); err != nil {
			return err
		}
	}
	return nil
}

func setting(config *Config, key, value string, more other) error {
	switch strings.ToLower(key) {
	case "server", "data source", "address", "addr":
		return parseServer(config, value)
	case "port":
		return intSetting(&config.Port, key, value)
	case "user id", "uid", "user":
		config.User = value
	case "password", "pwd":
		config.Password = value
	case "database", "initial catalog":
		config.Database = value
	case "app name", "application name":
		config.AppName = value
	case "encrypt":
		return parseEncrypt(config, value)
	case "trustservercertificate", "trust server certificate":
		return boolSetting(&config.TrustServerCertificate, key, value)
	case "connection timeout", "connect timeout", "dial timeout":
		var secs int
		if err := intSetting(&secs, key, value); err != nil {
			return err
		}
		config.DialTimeout = time.Duration(secs) * time.Second
	case "packet size":
		return intSetting(&config.PacketSize, key, value)
	case "statementcachecapacity":
		return intSetting(&config.StatementCacheCapacity, key, value)
	case "maxvaluesize":
		return intSetting(&config.MaxValueSize, key, value)
	case "loc":
		loc, err := time.LoadLocation(value)
		if err != nil {
			return fmt.Errorf("mssql: loc: %w", err)
		}
		config.Location = loc
	case "log", "keepalive", "workstation id":
		// go-mssqldb's logging and keepalive, and a name the server only
		// records: nothing the driver does differently.
	default:
		if more != nil {
			if ok, err := more(strings.ToLower(key), value); ok || err != nil {
				return err
			}
		}
		return fmt.Errorf("mssql: unknown setting %q", key)
	}
	return nil
}

// parseServer reads host, host,port or host:port. A named instance,
// host\instance, needs the browser service, which the driver does not ask.
func parseServer(config *Config, value string) error {
	value = strings.TrimPrefix(value, "tcp:")
	if strings.Contains(value, "\\") {
		return errors.New("mssql: a named instance needs its port: give host,port")
	}
	host, port, found := strings.Cut(value, ",")
	if !found && strings.Count(value, ":") == 1 {
		host, port, found = strings.Cut(value, ":")
	}
	config.Host = host
	if found {
		return intSetting(&config.Port, "port", strings.TrimSpace(port))
	}
	return nil
}

func parseEncrypt(config *Config, value string) error {
	switch strings.ToLower(value) {
	case "disable":
		config.Encrypt = EncryptOff
	case "false", "no", "optional":
		config.Encrypt = EncryptLogin
	case "true", "yes", "mandatory":
		config.Encrypt = EncryptOn
	default:
		return fmt.Errorf("mssql: unknown encrypt setting %q", value)
	}
	return nil
}

func boolSetting(dst *bool, key, value string) error {
	switch strings.ToLower(value) {
	case "yes":
		*dst = true
		return nil
	case "no":
		*dst = false
		return nil
	}
	b, err := strconv.ParseBool(value)
	if err != nil {
		return fmt.Errorf("mssql: %s is not a boolean", key)
	}
	*dst = b
	return nil
}

func intSetting(dst *int, key, value string) error {
	n, err := strconv.Atoi(value)
	if err != nil {
		return fmt.Errorf("mssql: %s is not a number", key)
	}
	*dst = n
	return nil
}
