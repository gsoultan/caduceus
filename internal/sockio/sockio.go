// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package sockio reads and writes a driver's socket without the Go
// scheduler's syscall bookkeeping.
//
// A driver on one connection spends most of its CPU in the kernel: one write
// for the query and one read for the reply. Go wraps every such call in
// entersyscall and exitsyscall so that sysmon can hand the goroutine's P to
// another goroutine should the call block. A client that waits on the network
// between queries lets sysmon fall asleep, and the next entersyscall wakes it
// again: a futex wake, a thread scheduled on another CPU, a nanosleep, on
// every query. In a virtual machine, where waking another CPU is an exit to
// the hypervisor, that is costly. Raw calls skip it for every call that does
// not have to wait: writes, and reads whose reply has already arrived.
//
// The socket is non-blocking, so a read or write never sleeps in the kernel;
// it returns EAGAIN, and the goroutine parks on the netpoller as it would
// with net.Conn. Issuing those calls with syscall.RawSyscall from inside
// syscall.RawConn leaves out the bookkeeping and keeps everything else the
// netpoller gives: deadlines, Close unblocking a reader, the fd's locks.
//
// # Parking
//
// A call that would block is the exception. sysmon, asleep while every P was
// idle, is woken only by an ordinary syscall or by a goroutine leaving one.
// If a goroutine parks on the netpoller with sysmon asleep and the other
// goroutines then keep every P busy without blocking, nothing polls the
// network and nothing preempts them: the parked goroutine waits until
// sysmon's next deep-sleep deadline, up to a minute. So before a call parks
// it tries once more as an ordinary syscall, which wakes sysmon as net.Conn
// would. That retry is the only bookkeeping left, and it is paid only by
// calls that wait anyway.
//
// Only calls that are short are made raw: a transfer larger than rawLimit
// goes through net.Conn, whose bookkeeping is then a small share of it.
package sockio

import (
	"net"
	"sync"
	"syscall"
)

// rawLimit is the largest read or write made without the scheduler's
// bookkeeping. Copying 64 KiB between the socket buffer and memory takes a
// few microseconds, about what the bookkeeping itself costs.
const rawLimit = 64 << 10

// Conn is a TCP or Unix socket whose short reads and writes skip the
// scheduler's syscall bookkeeping. Everything other than Read and Write is
// the socket's own.
type Conn struct {
	net.Conn
	raw syscall.RawConn

	// The callbacks handed to raw and what they work on, bound once so that
	// a call allocates nothing. Reads and writes have one each, since
	// net.Conn lets a Read and a Write run at the same time.
	reader, writer rawCall
}

// rawCall is one direction's raw call: the bytes it moves, what it moved and
// the error it ended with, and the callback RawConn runs it through.
type rawCall struct {
	// mu keeps two callers in the same direction from sharing the fields
	// below: net.Conn lets several goroutines call Write at once, and the
	// socket's own lock is taken only inside RawConn, after they are set.
	mu    sync.Mutex
	p     []byte
	n     int
	errno syscall.Errno
	run   func(fd uintptr) bool
}

// socket is what both *net.TCPConn and *net.UnixConn are.
type socket interface {
	net.Conn
	SyscallConn() (syscall.RawConn, error)
}

// Wrap returns conn with raw reads and writes where the platform has them
// and conn is a *net.TCPConn or *net.UnixConn, and conn itself otherwise. A
// connection of any other type, such as one a custom dialer built, is left
// alone, since what it does with its socket is its own.
func Wrap(conn net.Conn) net.Conn {
	if !supported {
		return conn
	}
	var s socket
	switch c := conn.(type) {
	case *net.TCPConn:
		s = c
	case *net.UnixConn:
		s = c
	default:
		return conn
	}
	raw, err := s.SyscallConn()
	if err != nil {
		return conn
	}
	c := &Conn{Conn: conn, raw: raw}
	c.bind()
	return c
}

// NetConn returns the socket underneath, for the code that needs its type.
func (c *Conn) NetConn() net.Conn { return c.Conn }

// SyscallConn returns the socket's raw connection.
func (c *Conn) SyscallConn() (syscall.RawConn, error) { return c.raw, nil }

// Unwrap returns the connection under any number of wrappers that say what
// they wrap with NetConn, such as TLS, GSSAPI and Conn.
func Unwrap(conn net.Conn) net.Conn {
	for {
		wrapped, ok := conn.(interface{ NetConn() net.Conn })
		if !ok {
			return conn
		}
		inner := wrapped.NetConn()
		if inner == nil || inner == conn {
			return conn
		}
		conn = inner
	}
}
