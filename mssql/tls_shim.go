// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"io"
	"net"
)

// tlsShim is the transport TLS runs over. During the handshake, TDS carries
// the TLS records inside PRELOGIN packets, so the shim wraps what TLS writes
// and unwraps what it reads; after it, the records go over the socket as they
// are.
type tlsShim struct {
	net.Conn
	handshaking bool
	pending     []byte
}

func (s *tlsShim) Read(p []byte) (int, error) {
	if !s.handshaking {
		return s.Conn.Read(p)
	}
	if len(s.pending) == 0 {
		var h [headerSize]byte
		if _, err := io.ReadFull(s.Conn, h[:]); err != nil {
			return 0, err
		}
		n := int(binary.BigEndian.Uint16(h[2:])) - headerSize
		if n < 0 {
			return 0, ErrMalformed
		}
		s.pending = make([]byte, n)
		if _, err := io.ReadFull(s.Conn, s.pending); err != nil {
			return 0, err
		}
	}
	n := copy(p, s.pending)
	s.pending = s.pending[n:]
	return n, nil
}

func (s *tlsShim) Write(p []byte) (int, error) {
	if !s.handshaking {
		return s.Conn.Write(p)
	}
	const chunk = 4096 - headerSize
	out := make([]byte, 0, len(p)+headerSize*(len(p)/chunk+1))
	for off := 0; off < len(p); off += chunk {
		end := min(off+chunk, len(p))
		status := byte(0)
		if end == len(p) {
			status = statusEOM
		}
		var h [headerSize]byte
		putHeader(h[:], packetPrelogin, status, headerSize+end-off, 1)
		out = append(append(out, h[:]...), p[off:end]...)
	}
	if _, err := s.Conn.Write(out); err != nil {
		return 0, err
	}
	return len(p), nil
}
