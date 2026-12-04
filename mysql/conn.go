// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/liveness"
)

// Conn is one connection to a MySQL or MariaDB server.
//
// A Conn belongs to one goroutine at a time. It has no lock: a pool hands it to
// one caller, and an application that shares one between goroutines must
// serialise them itself.
type Conn struct {
	netConn net.Conn
	config  *Config

	// keyAsked is set while the login has asked the server for its public
	// key, the only time a key it sends may be used.
	keyAsked bool

	// rbuf holds what has been read and not yet consumed, rbuf[r:w]. A packet
	// returned by readPacket is a slice of it, valid until the next read.
	rbuf []byte
	r, w int
	// wbuf is reused for every command written.
	wbuf []byte
	// seq is the sequence id the next packet, either way, must carry.
	seq byte

	caps          uint32
	status        uint16
	connectionID  uint32
	serverVersion string
	mariaDB       bool
	location      *time.Location
	maxPacket     int

	cache *statementCache
	// open is set while a result is being read: rows not read to the end.
	open bool
	// retry is set when a statement failed because the server had dropped
	// it, so that it is prepared again and run once more.
	retry bool
	// prefix holds whole packets to go out ahead of the next command; see send.
	prefix []byte
	// binder is reused to write every COM_STMT_EXECUTE's arguments.
	binder binder
	// begin is the BEGIN of a transaction that waits to go out ahead of its
	// first statement; see Begin.
	begin string
	// isolation is the SET TRANSACTION that goes out ahead of begin.
	isolation string
	// watcher is the context of the exchange in progress, if it can be
	// cancelled; see watch.
	watcher watcher

	// ready is set once the login is over: a statement can run from then
	// on, which a context that ends during it kills.
	ready, killed bool
	// dumping is set while the connection carries a binary log stream.
	dumping bool

	closed atomic.Bool
}

// ConnectionID is the server's id for this connection, which KILL takes.
func (c *Conn) ConnectionID() uint32 { return c.connectionID }

// ServerVersion is the version the server announced, such as "8.4.3" or
// "11.4.2-MariaDB".
func (c *Conn) ServerVersion() string { return c.serverVersion }

// MariaDB reports whether the server is MariaDB.
func (c *Conn) MariaDB() bool { return c.mariaDB }

// Config is the configuration the connection was opened with.
func (c *Conn) Config() *Config { return c.config }

// IsClosed reports whether the connection is closed or broken.
func (c *Conn) IsClosed() bool { return c.closed.Load() }

// Busy reports whether a result is open: rows not read to the end or closed.
// A busy connection must not be handed to anyone else.
func (c *Conn) Busy() bool { return c.open }

// InTransaction reports whether the server, as of its last reply, has a
// transaction open on this connection, or one begun here waits to be sent.
func (c *Conn) InTransaction() bool { return c.begin != "" || c.status&statusInTrans != 0 }

// Close sends COM_QUIT and closes the connection. It is idempotent.
func (c *Conn) Close(ctx context.Context) error {
	if c.closed.Swap(true) {
		return nil
	}
	if !c.open {
		deadline := time.Now().Add(time.Second)
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
		_ = c.netConn.SetWriteDeadline(deadline)
		c.seq = 0
		_ = c.writePacket(append(c.wbuf[:4], comQuit))
	}
	return c.netConn.Close()
}

// fail closes a connection that can no longer be trusted, as after an I/O error
// or a protocol violation, and returns err, or the context's error if the
// context is what interrupted the exchange.
func (c *Conn) fail(err error) error {
	if !c.closed.Swap(true) {
		_ = c.netConn.Close()
	}
	c.open = false
	if ctxErr := c.watcher.err(); ctxErr != nil {
		if c.ready && !c.killed {
			// Closing the socket does not stop the statement: the server
			// runs it on, holding its locks, until it next writes.
			c.killed = true
			go c.killQuery()
		}
		return ctxErr
	}
	return err
}

// killQuery stops the statement a cancelled exchange left running, from a
// connection of its own, as the protocol has no cancel of its own. It is
// bounded by killTimeout, and what it fails with is no one's business: the
// connection it is for is closed already.
func (c *Conn) killQuery() {
	ctx, cancel := context.WithTimeout(context.Background(), killTimeout)
	defer cancel()
	// A burst of timeouts, as when the server slows down for everyone at
	// once, would otherwise open one more connection for each, on top of
	// the pool, at the very moment the server is short of them.
	release, ok := killSlots.acquire(ctx, c.config.Network+"\x00"+c.config.Address)
	if !ok {
		return
	}
	defer release()
	killer, err := ConnectConfig(ctx, c.config)
	if err != nil {
		return
	}
	defer killer.Close(ctx)
	// A KILL that times out is not killed in turn: against a server that
	// hangs, that would never end.
	killer.killed = true
	_, _ = killer.run(ctx, "KILL QUERY "+strconv.FormatUint(uint64(c.connectionID), 10), nil)
}

// killTimeout bounds the KILL QUERY sent when a context ends mid-statement.
const killTimeout = 5 * time.Second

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
		return fmt.Errorf("mysql: connection is no longer usable: %w", err)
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
