// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import "encoding/binary"

// HeaderSize is the length of the common header every event of binlog format 4
// starts with: MySQL 5.0 and later, every MariaDB.
const HeaderSize = 19

// Header is the common header of an event.
type Header struct {
	// Timestamp is when the statement began, in seconds since 1970 UTC.
	Timestamp uint32
	Type      EventType
	// ServerID is the server that first wrote the event, which a chain of
	// replicas keeps.
	ServerID uint32
	// Size is the event's length, header and checksum included.
	Size uint32
	// LogPos is where the next event starts in the binary log file, or 0 for
	// an event the server made up for the stream, such as the first Rotate.
	LogPos uint32
	Flags  uint16
}

// Header flags.
const (
	// FlagArtificial marks an event the server generated for the stream
	// rather than read from the log.
	FlagArtificial uint16 = 0x20
	// FlagRelayLog marks an event a replica wrote to its relay log.
	FlagRelayLog uint16 = 0x40
)

// Artificial reports whether the server made the event up for the stream
// rather than read it from the log; its LogPos is then not a position.
func (h *Header) Artificial() bool { return h.Flags&FlagArtificial != 0 || h.LogPos == 0 }

// Head returns the header; it makes every event an Event.
func (h *Header) Head() *Header { return h }

func parseHeader(b []byte) (Header, bool) {
	if len(b) < HeaderSize {
		return Header{}, false
	}
	return Header{
		Timestamp: binary.LittleEndian.Uint32(b),
		Type:      EventType(b[4]),
		ServerID:  binary.LittleEndian.Uint32(b[5:]),
		Size:      binary.LittleEndian.Uint32(b[9:]),
		LogPos:    binary.LittleEndian.Uint32(b[13:]),
		Flags:     binary.LittleEndian.Uint16(b[17:]),
	}, true
}
