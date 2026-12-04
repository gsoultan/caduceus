// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

//go:build !linux

package sockio

const supported = false

// bind is never reached where Wrap returns the connection unchanged.
func (c *Conn) bind() {}
