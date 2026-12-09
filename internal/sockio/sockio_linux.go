// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

//go:build linux

package sockio

import (
	"io"
	"net"
	"os"
	"syscall"
	"unsafe"
)

const supported = true

// bind sets the callbacks once, so that no call allocates one.
func (c *Conn) bind() {
	c.reader.run = c.reader.read
	c.writer.run = c.writer.write
}

// Read reads like net.Conn's Read: at least one byte, or an error.
func (c *Conn) Read(p []byte) (int, error) {
	if len(p) == 0 || len(p) > rawLimit {
		return c.Conn.Read(p)
	}
	r := &c.reader
	r.mu.Lock()
	defer r.mu.Unlock()
	r.p, r.n, r.errno = p, 0, 0
	err := c.raw.Read(r.run)
	n, errno := r.n, r.errno
	r.p = nil
	if err != nil {
		return 0, c.opError("read", err)
	}
	if errno != 0 {
		return 0, c.opError("read", os.NewSyscallError("read", errno))
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

// read is the reader's callback: true once it has read or failed, false to
// wait for the socket to be readable.
func (r *rawCall) read(fd uintptr) bool {
	for {
		n, _, e := syscall.RawSyscall(syscall.SYS_READ, fd, uintptr(unsafe.Pointer(&r.p[0])), uintptr(len(r.p)))
		if e == syscall.EAGAIN {
			// About to park: try once more as an ordinary syscall, so that
			// sysmon is awake while this goroutine waits (see parking).
			n, _, e = syscall.Syscall(syscall.SYS_READ, fd, uintptr(unsafe.Pointer(&r.p[0])), uintptr(len(r.p)))
		}
		switch e {
		case syscall.EINTR:
			continue
		case syscall.EAGAIN:
			return false
		}
		r.n, r.errno = int(n), e
		return true
	}
}

// Write writes like net.Conn's Write: all of p, or an error.
func (c *Conn) Write(p []byte) (int, error) {
	if len(p) == 0 || len(p) > rawLimit {
		return c.Conn.Write(p)
	}
	w := &c.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	w.p, w.n, w.errno = p, 0, 0
	err := c.raw.Write(w.run)
	n, errno := w.n, w.errno
	w.p = nil
	if err != nil {
		return n, c.opError("write", err)
	}
	if errno != 0 {
		return n, c.opError("write", os.NewSyscallError("write", errno))
	}
	return n, nil
}

// write is the writer's callback: true once all of p is written or the
// write failed, false to wait for room in the socket.
func (w *rawCall) write(fd uintptr) bool {
	for w.n < len(w.p) {
		rest := w.p[w.n:]
		n, _, e := syscall.RawSyscall(syscall.SYS_WRITE, fd, uintptr(unsafe.Pointer(&rest[0])), uintptr(len(rest)))
		if e == syscall.EAGAIN {
			// As in read: about to park, so wake sysmon first.
			n, _, e = syscall.Syscall(syscall.SYS_WRITE, fd, uintptr(unsafe.Pointer(&rest[0])), uintptr(len(rest)))
		}
		switch e {
		case 0:
			w.n += int(n)
		case syscall.EINTR:
		case syscall.EAGAIN:
			return false
		default:
			w.errno = e
			return true
		}
	}
	return true
}

// opError wraps err as net.Conn's methods do, so that callers checking for a
// timeout, a closed connection or a reset see what they would have.
func (c *Conn) opError(op string, err error) error {
	if inner, ok := err.(*net.OpError); ok {
		// RawConn's own, which names the operation raw-read or raw-write.
		err = inner.Err
	}
	return &net.OpError{Op: op, Net: c.Conn.LocalAddr().Network(), Source: c.Conn.LocalAddr(), Addr: c.Conn.RemoteAddr(), Err: err}
}
