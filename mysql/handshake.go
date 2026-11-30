// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
)

// handshake is what the server's initial packet, protocol version 10, says.
type handshake struct {
	version      string
	connectionID uint32
	nonce        []byte
	caps         uint32
	plugin       string
}

func parseHandshake(p []byte) (handshake, error) {
	var h handshake
	if len(p) == 0 || p[0] != 10 {
		return h, fmt.Errorf("mysql: unsupported protocol version %d", firstByte(p))
	}
	end := bytes.IndexByte(p[1:], 0)
	if end < 0 || len(p) < 1+end+1+4+8+1+2 {
		return h, ErrMalformed
	}
	h.version = string(p[1 : 1+end])
	rest := p[1+end+1:]
	h.connectionID = binary.LittleEndian.Uint32(rest)
	h.nonce = append([]byte(nil), rest[4:12]...)
	h.caps = uint32(binary.LittleEndian.Uint16(rest[13:]))
	rest = rest[15:]
	if len(rest) < 16 {
		return h, nil
	}
	// charset(1) status(2) caps-upper(2) nonce-length(1) reserved(10)
	h.caps |= uint32(binary.LittleEndian.Uint16(rest[3:])) << 16
	nonceLen := int(rest[5])
	rest = rest[16:]
	if h.caps&clientSecureConnection != 0 {
		n := max(13, nonceLen-8)
		if len(rest) < n {
			return h, ErrMalformed
		}
		h.nonce = append(h.nonce, bytes.TrimRight(rest[:n], "\x00")...)
		rest = rest[n:]
	}
	if h.caps&clientPluginAuth != 0 {
		if end := bytes.IndexByte(rest, 0); end >= 0 {
			rest = rest[:end]
		}
		h.plugin = string(rest)
	}
	return h, nil
}

func (h handshake) mariaDB() bool { return strings.Contains(h.version, "MariaDB") }

// serverVersion strips the "5.5.5-" MariaDB puts ahead of its version for the
// sake of old clients.
func (h handshake) serverVersion() string { return strings.TrimPrefix(h.version, "5.5.5-") }

func firstByte(p []byte) byte {
	if len(p) == 0 {
		return 0
	}
	return p[0]
}
