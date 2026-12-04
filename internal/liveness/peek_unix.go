// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package liveness

import (
	"errors"
	"io"
	"net"
	"syscall"
)

// peek reports whether anything is waiting to be read on socket, without
// reading it or waiting for it, and io.EOF once the peer has hung up.
func peek(socket net.Conn) (bool, error) {
	raw := rawSocket(socket)
	if raw == nil {
		return false, nil
	}
	var n int
	var recvErr error
	var probe [1]byte
	err := raw.Read(func(fd uintptr) bool {
		n, _, recvErr = syscall.Recvfrom(int(fd), probe[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
		return true
	})
	switch {
	case err != nil:
		return false, err
	case errors.Is(recvErr, syscall.EAGAIN), errors.Is(recvErr, syscall.EWOULDBLOCK):
		return false, nil
	case recvErr != nil:
		return false, recvErr
	case n == 0:
		return false, io.EOF
	}
	return true, nil
}
