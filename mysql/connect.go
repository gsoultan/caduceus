// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"net"
	"strings"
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
// keeps and must not be changed afterwards. A pool that opens many connections
// parses once and passes a Copy to each.
func ConnectConfig(ctx context.Context, config *Config) (*Conn, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, config.dialTimeout())
		defer cancel()
	}
	dialer := net.Dialer{KeepAlive: 30 * time.Second}
	netConn, err := dialer.DialContext(ctx, network(config), config.Address)
	if err != nil {
		return nil, err
	}
	c := newConn(netConn, config)
	if err := c.watcher.start(ctx, netConn); err != nil {
		_ = netConn.Close()
		return nil, err
	}
	err = c.login(ctx)
	c.watcher.finish(c.netConn)
	if err != nil {
		_ = c.netConn.Close()
		return nil, err
	}
	c.ready = true
	if err := c.setParams(ctx); err != nil {
		_ = c.Close(ctx)
		return nil, err
	}
	return c, nil
}

func network(config *Config) string {
	if config.Network == "" {
		return "tcp"
	}
	return config.Network
}

func newConn(netConn net.Conn, config *Config) *Conn {
	if tcp, ok := netConn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	netConn = sockio.Wrap(netConn)
	c := &Conn{
		netConn:   netConn,
		config:    config,
		rbuf:      make([]byte, readBufferSize),
		wbuf:      make([]byte, 0, 4096),
		location:  config.location(),
		maxPacket: config.maxPacket(),
	}
	if n := config.statements(); n > 0 {
		c.cache = newStatementCache(n)
	}
	return c
}

// setParams sets the session variables of Config.Params in one statement.
func (c *Conn) setParams(ctx context.Context) error {
	if len(c.config.Params) == 0 {
		return nil
	}
	var b strings.Builder
	b.WriteString("SET ")
	first := true
	for name, value := range c.config.Params {
		if !first {
			b.WriteString(", ")
		}
		first = false
		b.WriteString(QuoteIdentifier(name))
		b.WriteString(" = ")
		b.WriteString(value)
	}
	_, err := c.run(ctx, b.String(), nil)
	return err
}
