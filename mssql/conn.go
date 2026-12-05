// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/liveness"
)

// Conn is one connection to SQL Server.
//
// A Conn belongs to one goroutine at a time. It has no lock: a pool hands it to
// one caller, and an application that shares one between goroutines must
// serialise them itself.
type Conn struct {
	// netConn is what packets are read from and written to: the socket, or
	// TLS over it.
	netConn net.Conn
	// raw is the socket.
	raw    net.Conn
	config *Config

	// in buffers what has been read off netConn, packet headers and all.
	in     []byte
	ir, iw int
	// buf holds the payload of the message being read, headers stripped:
	// buf[r:w] is unread. mark is where a row being parsed began, which
	// compacting the buffer must keep.
	buf     []byte
	r, w    int
	mark    int
	eom     bool
	reading bool

	// wbuf is reused for every message written, and out for splitting one
	// into packets.
	wbuf []byte
	out  []byte

	packetSize int
	location   *time.Location
	maxValue   int

	// tx is the transaction descriptor the server gave the open
	// transaction, sent with every request; zero outside one.
	tx [8]byte
	// begin is a BEGIN TRANSACTION waiting to go out with the next request.
	begin string

	// sentBegin is the BEGIN of the reply being read, which endReply puts
	// back if it did not run; began is whether the server began a
	// transaction in that reply, which says it did.
	sentBegin string
	began     bool
	// txOpen is whether a Tx is open on the connection, and aborted whether
	// the server ended its transaction under it.
	txOpen, aborted bool
	// reset asks the server to reset the session before the next request.
	reset bool

	cache  *statementCache
	binder binder
	// unprep are handles the cache let go of, released with the next RPC.
	unprep []int32
	// stmt is the prepared statement the request ran on, and pending one
	// it prepares, which the handle in the reply makes stmt.
	stmt, pending *statement
	// lastRaw and lastColumns are the last result's COLMETADATA and what
	// was read from it, which a result of the same shape reuses.
	lastRaw     []byte
	lastColumns []Column

	// The reply being read: the errors in it, whether it is over, the rows
	// its statements changed, and whether a result is being read, whose
	// DONE counts rows returned rather than changed.
	errs  []*Error
	ended bool
	// canceled is whether the server acknowledged an Attention in it.
	canceled bool
	affected int64
	inResult bool
	scratch  []byte
	nulls    []byte

	open    bool
	watcher watcher
	// awaiting is a request sent whole whose reply has not been read to its
	// end, which the server may still be running.
	awaiting bool
	// ready is a connection logged in: a login cut off is closed without an
	// Attention, which only a request can take.
	ready bool

	// amu orders Cancel against the end of a reply. inFlight is a request
	// sent whole whose reply has not ended; attn an Attention sent whose
	// acknowledgement has not been read.
	amu      sync.Mutex
	inFlight bool
	attn     bool

	serverVersion uint32
	database      string
	closed        atomic.Bool
}

// IsClosed reports whether the connection is closed or broken.
func (c *Conn) IsClosed() bool { return c.closed.Load() }

// Busy reports whether a result is open: rows not read to the end or closed.
// A busy connection must not be handed to anyone else.
func (c *Conn) Busy() bool { return c.open }

// InTransaction reports whether a transaction is open on the connection, or
// one begun here waits to be sent.
func (c *Conn) InTransaction() bool { return c.txOpen || c.begin != "" || c.tx != [8]byte{} }

// TransactionDescriptor is the descriptor of the transaction open on the
// server, zero outside one.
func (c *Conn) TransactionDescriptor() [8]byte { return c.tx }

// ServerVersion is the server's version as major.minor.build packed into a
// uint32, as LOGINACK reports it: 0x10000xxx for SQL Server 2022.
func (c *Conn) ServerVersion() uint32 { return c.serverVersion }

// Database is the session's current database, as the server last reported.
func (c *Conn) Database() string { return c.database }

// Config is the configuration the connection was opened with.
func (c *Conn) Config() *Config { return c.config }

// Close closes the connection. It is idempotent. TDS has no goodbye: the
// server ends the session when the socket closes.
func (c *Conn) Close(context.Context) error {
	if c.closed.Swap(true) {
		return nil
	}
	return c.netConn.Close()
}

// fail closes a connection that can no longer be trusted and returns err, or
// the context's error if the context is what interrupted the exchange.
func (c *Conn) fail(err error) error {
	ctxErr := c.watcher.err()
	if !c.closed.Swap(true) {
		if ctxErr != nil && c.ready && c.awaiting {
			c.attention()
		}
		_ = c.netConn.Close()
	}
	c.open = false
	c.awaiting = false
	if ctxErr != nil {
		return ctxErr
	}
	return err
}

// attention asks the server to stop the request a cancelled exchange left
// running. Closing the socket alone does not: the server runs the statement
// on, holding its locks, until it next writes to the client. The packet is
// written whole or not at all within attentionTimeout, and nothing is waited
// for in reply, since the connection is closed right after.
func (c *Conn) attention() {
	// The watcher's interruption may still be on its way: if it ran after
	// the deadline below, it would cut the Attention off before it is sent.
	c.watcher.disarm()
	_ = c.netConn.SetWriteDeadline(time.Now().Add(attentionTimeout))
	var packet [headerSize]byte
	putHeader(packet[:], packetAttention, statusEOM, headerSize, 1)
	_, _ = c.netConn.Write(packet[:])
}

// attentionTimeout bounds the write of an Attention packet.
const attentionTimeout = time.Second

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
	if err := liveness.Check(c.netConn, c.raw); err != nil {
		_ = c.fail(err)
		return fmt.Errorf("mssql: connection is no longer usable: %w", err)
	}
	return nil
}
