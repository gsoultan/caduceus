// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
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
// keeps and must not be changed afterwards.
func ConnectConfig(ctx context.Context, config *Config) (*Conn, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, config.dialTimeout())
		defer cancel()
	}
	dialer := net.Dialer{KeepAlive: 30 * time.Second}
	raw, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(config.Host, strconv.Itoa(config.port())))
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
		if tlsConfig.ServerName == "" {
			tlsConfig.ServerName = config.Host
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
		settings: encodeSettings(config.Settings),
	}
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
