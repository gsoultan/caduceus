// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"context"
	"net"
	"sync/atomic"
	"time"
)

// initialReadBuffer is what a connection reads through until a message needs
// more. Everything per connection is multiplied by the pool size, so it starts
// small and grows only for the connection that receives a large row.
const initialReadBuffer = 8 << 10

// shrinkAbove is the size past which a buffer grown for one large message is
// let go once that message has been consumed, so a single wide row does not pin
// its size for the connection's lifetime.
const shrinkAbove = 256 << 10

// streamReadBuffer is what the buffer grows to while a result streams in
// faster than it is read: a read that fills it means more was waiting. Eight
// times fewer reads for a large result, and given back once the connection has
// stopped reading results the initial buffer could not hold, so a connection
// holds it only while it is reading large results.
const streamReadBuffer = 64 << 10

// calmExchanges is how many exchanges in a row must have no use for a grown
// read buffer before it is given back. One was too few: the windows of a
// pipeline fill it every other time, and it was freed and grown again for
// each, 22 MiB of garbage for a million statements.
const calmExchanges = 8

// Conn is one connection to PostgreSQL after login.
//
// It is owned by one goroutine at a time; only IsClosed and CancelRequest may be
// called from another.
type Conn struct {
	netConn net.Conn
	config  *Config

	// rbuf[rpos:rend] is received but not yet consumed. A message is only ever
	// consumed whole, so a read interrupted by a deadline leaves the stream
	// exactly where it was and the connection usable.
	rbuf       []byte
	rpos, rend int
	// loggingIn is the login in progress, whose messages are held to
	// maxLoginMessageSize: the server has proved nothing yet.
	loggingIn bool
	// streaming is a last read that filled the buffer and brought at least
	// half of it, which means more was waiting than there was room for. got
	// is how much the exchange in hand has read, as far as it matters, and
	// used whether that exchange is one the buffer is the right size for.
	// calm counts the exchanges in a row that ended without being one: after
	// calmExchanges of them the buffer is larger than what the connection is
	// being used for, and is given back. A connection that reads large
	// results back to back keeps its buffer between them.
	streaming, used bool
	calm            uint8
	got             int
	// wbuf is lent to the caller by Buffer and returned by Send, so encoding a
	// query allocates nothing once the connection has warmed up.
	wbuf []byte

	pid    uint32
	secret []byte
	// protocol is the protocol version the connection speaks: what it asked
	// for, or the older one the server offered instead.
	protocol ProtocolVersion
	params   map[string]string
	txStatus byte

	notifications []Notification
	// dropped counts the notifications pushed out of a full queue.
	dropped uint64

	// mark coalesces the wakeups of a long result.
	mark watermark

	// overdue is a read or a write that has run into a deadline since the
	// last exchange began. Between exchanges that is a wait ending; inside one
	// it is a reply left unread, which the exchange's Guard answers by closing
	// the connection.
	// It is atomic because a COPY reads its replies on a goroutine of its
	// own while it writes.
	overdue atomic.Bool
	// wrote is anything written since Watch, which is what makes an exchange
	// that failed unsafe to retry.
	wrote bool

	closed atomic.Bool
}

// PID returns the server process serving this connection.
func (c *Conn) PID() uint32 { return c.pid }

// ProtocolVersion returns the protocol version the connection speaks: 3.2
// with PostgreSQL 18 and later, 3.0 with an older server or a pooler that
// knows only 3.0.
func (c *Conn) ProtocolVersion() ProtocolVersion { return c.protocol }

// TxStatus returns the transaction status from the last ReadyForQuery: TxIdle,
// TxActive or TxFailed.
func (c *Conn) TxStatus() byte { return c.txStatus }

// ParameterStatus returns a setting the server reported, such as server_version
// or standard_conforming_strings, or the empty string.
func (c *Conn) ParameterStatus(name string) string { return c.params[name] }

// IsClosed reports whether the connection can no longer carry traffic. It does
// no I/O. Safe from any goroutine.
func (c *Conn) IsClosed() bool { return c.closed.Load() }

// Config returns the configuration the connection was opened with. It must not
// be modified.
func (c *Conn) Config() *Config { return c.config }

// NetConn returns the underlying network connection.
func (c *Conn) NetConn() net.Conn { return c.netConn }

// Buffer returns an empty slice to encode frontend messages into, reusing the
// connection's write buffer. Hand the result to Send.
func (c *Conn) Buffer() []byte { return c.wbuf[:0] }

// Send writes encoded messages. The slice becomes the connection's write buffer
// again, so it must not be used after Send returns.
func (c *Conn) Send(messages []byte) error {
	if c.closed.Load() {
		return ErrClosed
	}
	n, err := c.netConn.Write(messages)
	c.wrote = c.wrote || n > 0
	if cap(messages) <= shrinkAbove {
		c.wbuf = messages[:0]
	} else {
		c.wbuf = nil
	}
	if err != nil {
		return c.unsent(err)
	}
	return nil
}

// Write writes encoded messages from a buffer the caller keeps, for one sent a
// part at a time. Send, by contrast, takes its slice back as the write buffer.
func (c *Conn) Write(messages []byte) error {
	if c.closed.Load() {
		return ErrClosed
	}
	n, err := c.netConn.Write(messages)
	c.wrote = c.wrote || n > 0
	if err != nil {
		return c.unsent(err)
	}
	return nil
}

// unsent closes the connection after a write that failed, part of which may
// have gone out, and returns the error. One that ran into a deadline is
// remembered for the exchange's Guard, which says whose deadline it was.
func (c *Conn) unsent(err error) error {
	if isTimeout(err) {
		c.overdue.Store(true)
	}
	return c.fail(err)
}

// Keep leaves the buffer last lent by Buffer with the caller, who will send it
// with Write. The next Buffer starts another.
func (c *Conn) Keep() { c.wbuf = nil }

// Notifications removes and returns the notifications received so far.
func (c *Conn) Notifications() []Notification {
	pending := c.notifications
	c.notifications = nil
	return pending
}

// DroppedNotifications is how many notifications have been dropped, oldest
// first, because the queue was full; see Config.MaxQueuedNotifications.
func (c *Conn) DroppedNotifications() uint64 { return c.dropped }

// Close sends Terminate and closes the connection. It is idempotent, and it is
// bounded by ctx and by a short grace period whatever ctx says, so a dead server
// cannot hold up shutdown.
func (c *Conn) Close(ctx context.Context) error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	deadline := time.Now().Add(closeGrace)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = c.netConn.SetWriteDeadline(deadline)
	_, _ = c.netConn.Write(AppendTerminate(nil))
	return c.netConn.Close()
}

// Abort closes the connection at once, without Terminate. Unlike every other
// method it may be called while another goroutine reads the connection, which
// it then wakes with an error.
func (c *Conn) Abort() { _ = c.fail(ErrClosed) }

// closeGrace bounds the Terminate sent on Close.
const closeGrace = time.Second

// fail closes the connection after an error that leaves it unusable, and
// returns the error.
func (c *Conn) fail(err error) error {
	if c.closed.CompareAndSwap(false, true) {
		_ = c.netConn.Close()
	}
	return err
}
