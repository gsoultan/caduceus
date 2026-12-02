// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import "encoding/binary"

// okPacket is the part of an OK packet, or of the EOF that ends a result, a
// caller sees.
type okPacket struct {
	affectedRows uint64
	lastInsertID uint64
	status       uint16
	warnings     uint16
}

// parseOK reads an OK packet, whose first byte is 0x00, or 0xfe where it ends
// a result.
func parseOK(p []byte) (okPacket, bool) {
	var ok okPacket
	if len(p) == 0 {
		return ok, false
	}
	rest := p[1:]
	var n int
	if ok.affectedRows, _, n = readLenenc(rest); n == 0 {
		return ok, false
	}
	rest = rest[n:]
	if ok.lastInsertID, _, n = readLenenc(rest); n == 0 {
		return ok, false
	}
	rest = rest[n:]
	if len(rest) < 4 {
		return ok, len(rest) == 0
	}
	ok.status = binary.LittleEndian.Uint16(rest)
	ok.warnings = binary.LittleEndian.Uint16(rest[2:])
	return ok, true
}

// parseEOF reads an EOF packet of the old protocol: 0xfe, warnings, status.
func parseEOF(p []byte) okPacket {
	var ok okPacket
	if len(p) >= 5 {
		ok.warnings = binary.LittleEndian.Uint16(p[1:])
		ok.status = binary.LittleEndian.Uint16(p[3:])
	}
	return ok
}

// isEOF reports whether p is the packet that ends a result: 0xfe, and short
// enough that it cannot be a row whose first value is 0xfe-prefixed.
func isEOF(p []byte) bool { return len(p) > 0 && p[0] == headerEOF && len(p) < 0xffffff }
