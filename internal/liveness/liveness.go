// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package liveness checks, between exchanges and without a round trip,
// whether a connection's server has hung up on it. The mysql, mssql and
// clickhouse pools use it on a connection that has sat idle, so that one the
// server closed meanwhile, by a restart, a failover or an idle timeout of its
// own or of a load balancer in front of it, is dropped rather than handed to
// a caller whose statement would then fail on it.
package liveness

import (
	"errors"
	"io"
	"net"
	"syscall"
	"time"
)

// ErrUnasked is a server that sent something between exchanges, where none
// of these protocols has it send anything but, at most, an error before it
// hangs up.
var ErrUnasked = errors.New("the server sent data on an idle connection")

// readWait bounds the read that looks behind a TLS record waiting on an idle
// connection.
const readWait = time.Millisecond

// Check reports whether an idle connection still looks usable: nil if so, an
// error if the server has hung up or sent something unasked. It never waits
// on the server for more than a millisecond.
//
// socket is the network connection under any TLS, which is looked at without
// being read; data is what the connection reads through, socket itself or a
// TLS connection over it. Something waiting on socket is read through data,
// with a short deadline: TLS has records of its own that carry nothing for
// the protocol, such as TLS 1.3 session tickets, and those leave the
// connection as usable as it was. Anything else read is the server's, and
// the connection is no longer at a boundary the caller can trust, so the
// caller must close it whatever Check returns.
//
// Off Linux, macOS and the BSDs it reports every connection usable.
func Check(data, socket net.Conn) error {
	waiting, err := peek(socket)
	if err != nil {
		return err
	}
	if !waiting {
		return nil
	}
	if err := data.SetReadDeadline(time.Now().Add(readWait)); err != nil {
		return err
	}
	var scratch [64]byte
	n, err := data.Read(scratch[:])
	_ = data.SetReadDeadline(time.Time{})
	switch {
	case n > 0:
		return ErrUnasked
	case err == nil:
		return nil
	case timeout(err):
		// Only records of TLS's own were waiting.
		return nil
	case errors.Is(err, io.EOF):
		return io.EOF
	}
	return err
}

func timeout(err error) bool {
	var t net.Error
	return errors.As(err, &t) && t.Timeout()
}

// rawSocket returns the socket under conn, or nil where it has none.
func rawSocket(conn net.Conn) syscall.RawConn {
	socket, ok := conn.(syscall.Conn)
	if !ok {
		return nil
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return nil
	}
	return raw
}
