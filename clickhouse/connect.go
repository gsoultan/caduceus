// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/sockio"
)

// Connect parses connString with ParseConfig and connects.
func Connect(ctx context.Context, connString string) (*Conn, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	return ConnectConfig(ctx, config)
}

// ConnectConfig connects with a parsed configuration, which the connection
// keeps and must not be changed afterwards. With Fallbacks, the servers are
// tried in OpenStrategy's order until one answers; each is given
// DialTimeout when ctx has no deadline. A server that refuses the user or
// the database is not passed over: its error is returned, since the next
// would refuse them too.
func ConnectConfig(ctx context.Context, config *Config) (*Conn, error) {
	servers := config.servers()
	var errs []error
	for _, a := range servers {
		c, err := connectTo(ctx, config, a)
		if err == nil {
			return c, nil
		}
		var exception *Exception
		if errors.As(err, &exception) || ctx.Err() != nil || len(servers) == 1 {
			return nil, err
		}
		errs = append(errs, fmt.Errorf("%s: %w", net.JoinHostPort(a.Host, strconv.Itoa(a.Port)), err))
	}
	return nil, fmt.Errorf("clickhouse: no server could be reached: %w", errors.Join(errs...))
}

// roundRobin is where the next connection of OpenRoundRobin starts.
var roundRobin atomic.Uint64

// servers returns the servers to try, in order, each with its port.
func (c *Config) servers() []Address {
	all := make([]Address, 0, 1+len(c.Fallbacks))
	all = append(all, Address{c.Host, c.Port})
	all = append(all, c.Fallbacks...)
	for i := range all {
		if all[i].Port <= 0 {
			all[i].Port = c.port()
		}
		if all[i].Host == "" {
			all[i].Host = "localhost"
		}
	}
	if len(all) > 1 {
		start := 0
		switch c.OpenStrategy {
		case OpenRoundRobin:
			start = int((roundRobin.Add(1) - 1) % uint64(len(all)))
		case OpenRandom:
			start = rand.IntN(len(all))
		}
		all = append(all[start:], all[:start]...)
	}
	return all
}

// connectTo connects to one server.
func connectTo(ctx context.Context, config *Config, a Address) (*Conn, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, config.dialTimeout())
		defer cancel()
	}
	dialer := net.Dialer{KeepAlive: 30 * time.Second}
	raw, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(a.Host, strconv.Itoa(a.Port)))
	if err != nil {
		return nil, err
	}
	if tcp, ok := raw.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	raw = sockio.Wrap(raw)
	netConn := raw
	if config.TLS != nil {
		tlsConfig := config.TLS.Clone()
		if tlsConfig.ServerName == "" || (tlsConfig.ServerName == config.Host && a.Host != config.Host) {
			tlsConfig.ServerName = a.Host
		}
		netConn = tls.Client(raw, tlsConfig)
	}
	c := &Conn{
		netConn:  netConn,
		config:   config,
		buf:      make([]byte, inBufferSize),
		pin:      -1,
		wbuf:     make([]byte, 0, 4096),
		maxBlock: config.maxBlockSize(),
		compress: config.Compress,
	}
	settings := config.Settings
	if c.compress {
		// The server compresses with the method this names, which the
		// driver must be able to read.
		method, ok := config.Settings[settingCompression]
		if ok && !strings.EqualFold(method, "lz4") {
			_ = raw.Close()
			return nil, fmt.Errorf("clickhouse: %s=%s: the driver compresses with LZ4", settingCompression, method)
		}
		if !ok {
			settings = merged(config.Settings, map[string]string{settingCompression: "LZ4"})
		}
	}
	c.settings = encodeSettings(settings, false)
	c.batchSettings = encodeSettings(settings, true)
	if err := c.watcher.start(ctx, raw); err != nil {
		_ = raw.Close()
		return nil, err
	}
	err = c.handshake()
	c.watcher.finish(raw)
	if err != nil {
		_ = c.netConn.Close()
		return nil, err
	}
	return c, nil
}

// handshake trades hellos.
func (c *Conn) handshake() error {
	b := appendUvarint(c.wbuf[:0], clientHello)
	b = appendString(b, clientName)
	b = appendUvarint(b, clientVersionMajor)
	b = appendUvarint(b, clientVersionMinor)
	b = appendUvarint(b, clientRevision)
	b = appendString(b, c.config.Database)
	b = appendString(b, c.config.user())
	b = appendString(b, c.config.Password)
	c.wbuf = b
	if err := c.send(); err != nil {
		return err
	}
	packet, err := c.uvarint()
	if err != nil {
		return err
	}
	switch packet {
	case serverHello:
	case serverException:
		return c.fail(c.exception())
	default:
		return c.fail(fmt.Errorf("clickhouse: packet %d in place of the server's hello: %w", packet, ErrMalformed))
	}
	if err := c.readHello(); err != nil {
		return err
	}
	if c.revision >= revAddendum {
		// The quota key, empty.
		c.wbuf = appendString(c.wbuf[:0], "")
		return c.send()
	}
	return nil
}

func (c *Conn) readHello() error {
	s := &c.server
	var err error
	if s.Name, err = c.string(); err != nil {
		return err
	}
	if s.Major, err = c.uvarint(); err != nil {
		return err
	}
	if s.Minor, err = c.uvarint(); err != nil {
		return err
	}
	revision, err := c.uvarint()
	if err != nil {
		return err
	}
	c.revision = min(revision, clientRevision)
	s.Revision = c.revision
	if c.revision >= revServerTimezone {
		if s.Timezone, err = c.string(); err != nil {
			return err
		}
	}
	if c.revision >= revServerDisplayName {
		if s.DisplayName, err = c.string(); err != nil {
			return err
		}
	}
	if c.revision >= revVersionPatch {
		if s.Patch, err = c.uvarint(); err != nil {
			return err
		}
	}
	c.location = c.config.Location
	if c.location == nil {
		c.location = time.UTC
		if loc, err := time.LoadLocation(s.Timezone); err == nil && s.Timezone != "" {
			c.location = loc
		}
	}
	return nil
}

// exception reads an Exception packet, nested exceptions and all.
func (c *Conn) exception() error {
	var first, last *Exception
	for range 64 {
		e := &Exception{}
		code, err := c.uint32()
		if err != nil {
			return err
		}
		e.Code = int32(code)
		if e.Name, err = c.string(); err != nil {
			return err
		}
		if e.Message, err = c.string(); err != nil {
			return err
		}
		if e.StackTrace, err = c.string(); err != nil {
			return err
		}
		nested, err := c.byte()
		if err != nil {
			return err
		}
		if first == nil {
			first = e
		} else {
			last.Nested = e
		}
		last = e
		if nested == 0 {
			return first
		}
	}
	return c.fail(fmt.Errorf("clickhouse: exceptions nested too deep: %w", ErrMalformed))
}
