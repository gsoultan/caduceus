// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly)

package liveness

import "net"

// peek cannot look at the socket here, and says nothing is waiting.
func peek(net.Conn) (bool, error) { return false, nil }
