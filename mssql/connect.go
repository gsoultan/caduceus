// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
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
	c := &Conn{
		netConn:    raw,
		raw:        raw,
		config:     config,
		in:         make([]byte, inBufferSize),
		buf:        make([]byte, inBufferSize),
		wbuf:       make([]byte, 0, 4096),
		packetSize: 4096,
		location:   config.location(),
		maxValue:   config.maxValue(),
		database:   config.Database,
	}
	if n := config.statements(); n > 0 {
		c.cache = newStatementCache(n)
	}
	if err := c.watcher.start(ctx, raw); err != nil {
		_ = raw.Close()
		return nil, err
	}
	err = c.login(ctx)
	c.watcher.finish(raw)
	if err != nil {
		_ = c.netConn.Close()
		_ = raw.Close()
		return nil, err
	}
	c.ready = true
	// The login's own reply is read by login, which tracks no Cancel.
	c.inFlight = false
	return c, nil
}
