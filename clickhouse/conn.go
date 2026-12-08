// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/liveness"
)

// Conn is one connection to ClickHouse, over its native TCP protocol.
//
// A Conn belongs to one goroutine at a time. It has no lock: a pool hands it
// to one caller, and an application that shares one between goroutines must
// serialise them itself.
type Conn struct {
	netConn net.Conn
	config  *Config

	// buf holds what has been read: buf[r:w] is unread. pin is where the
	// block being read began, which compacting the buffer keeps, or -1.
	buf  []byte
	r, w int
	pin  int
	// wbuf is reused for every message written.
	wbuf []byte

	// compress is whether blocks travel compressed. While a compressed block
	// is read, frames is set and raw[rawR:] holds what has been read off
	// the socket and not yet decompressed. zbuf is reused to compress.
	compress bool
	frames   bool
	raw      []byte
	rawR     int
	zbuf     []byte

	revision uint64
	server   ServerInfo
	location *time.Location
	maxBlock int
	settings []byte
	// batchSettings are settings for a Batch's INSERT: settings with
	// async_insert off, unless the configuration sets it.
	batchSettings []byte
	// preamble and postamble are what every Query packet carries around
	// its settings, encoded once.
	preamble, postamble []byte
	// zones caches the locations named by column types.
	zones map[string]*time.Location

	// binder rewrites and encodes the arguments of a query.
	binder binder
	// progress totals what the server reported of the running query.
	progress Progress
	// result is the block of the open result, whose decoders the next
	// result of the same columns reuses; aside takes the blocks no caller
	// reads, of profile events and logs.
	result block
	aside  block
	// batchTypes and batchEncoders are the last batch's, which the next
	// batch of the same column types reuses.
	batchTypes    []string
	batchEncoders []encoder

	open    bool
	watcher watcher
	closed  atomic.Bool
}

// IsClosed reports whether the connection is closed or broken.
func (c *Conn) IsClosed() bool { return c.closed.Load() }

// Busy reports whether a result or a batch is open. A busy connection must
// not be handed to anyone else.
func (c *Conn) Busy() bool { return c.open }

// Server describes the server, as its hello did.
func (c *Conn) Server() ServerInfo { return c.server }

// Config is the configuration the connection was opened with.
func (c *Conn) Config() *Config { return c.config }

// Close closes the connection. It is idempotent. The protocol has no goodbye:
// the server ends the session when the socket closes.
func (c *Conn) Close(context.Context) error {
	if c.closed.Swap(true) {
		return nil
	}
	return c.netConn.Close()
}

// fail closes a connection that can no longer be trusted and returns err, or
// the context's error if the context is what interrupted the exchange.
func (c *Conn) fail(err error) error {
	if !c.closed.Swap(true) {
		_ = c.netConn.Close()
	}
	c.open = false
	if ctxErr := c.watcher.err(); ctxErr != nil {
		return ctxErr
	}
	return err
}

// enter begins an exchange watched by ctx.
func (c *Conn) enter(ctx context.Context) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if c.open {
		return ErrConnBusy
	}
	if err := c.watcher.start(ctx, c.netConn); err != nil {
		return err
	}
	c.open = true
	c.progress = Progress{}
	return nil
}

// leave ends the exchange.
func (c *Conn) leave() {
	c.open = false
	c.watcher.finish(c.netConn)
}

// CheckConn reports, without a round trip and without waiting on the server,
// whether a connection between exchanges still looks usable. A server that
// hung up, by a restart, a failover or an idle timeout of its own or of a load
// balancer in front of it, or that sent something unasked, is found, and the
// connection closed and the error returned. It cannot see a peer that
// vanished without a word, which only a statement, or TCP keepalives, can
// find. Off Linux, macOS and the BSDs it can only see a connection already
// closed. A busy connection is not looked at.
func (c *Conn) CheckConn() error {
	if c.closed.Load() {
		return ErrClosed
	}
	if c.open {
		return nil
	}
	if err := liveness.Check(c.netConn, socketOf(c.netConn)); err != nil {
		_ = c.fail(err)
		return fmt.Errorf("clickhouse: connection is no longer usable: %w", err)
	}
	return nil
}

// socketOf is the network connection under TLS, or conn itself.
func socketOf(conn net.Conn) net.Conn {
	if t, ok := conn.(*tls.Conn); ok {
		return t.NetConn()
	}
	return conn
}
