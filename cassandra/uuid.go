// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"sync"
	"time"
)

// UUID is a uuid or timeuuid.
type UUID [16]byte

// String is the UUID in its canonical form.
func (u UUID) String() string {
	var b [36]byte
	hex.Encode(b[0:8], u[0:4])
	b[8] = '-'
	hex.Encode(b[9:13], u[4:6])
	b[13] = '-'
	hex.Encode(b[14:18], u[6:8])
	b[18] = '-'
	hex.Encode(b[19:23], u[8:10])
	b[23] = '-'
	hex.Encode(b[24:], u[10:])
	return string(b[:])
}

// MarshalText implements encoding.TextMarshaler.
func (u UUID) MarshalText() ([]byte, error) { return []byte(u.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler.
func (u *UUID) UnmarshalText(b []byte) error {
	v, err := ParseUUID(string(b))
	*u = v
	return err
}

// ParseUUID parses a UUID in its canonical form, or as 32 hex digits.
func ParseUUID(s string) (UUID, error) {
	var u UUID
	var digits [32]byte
	n := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '-' && (i == 8 || i == 13 || i == 18 || i == 23) && len(s) == 36 {
			continue
		}
		if n == 32 {
			return u, errors.New("cassandra: invalid UUID " + s)
		}
		digits[n] = s[i]
		n++
	}
	if n != 32 {
		return u, errors.New("cassandra: invalid UUID " + s)
	}
	if _, err := hex.Decode(u[:], digits[:]); err != nil {
		return u, errors.New("cassandra: invalid UUID " + s)
	}
	return u, nil
}

// RandomUUID returns a version 4 UUID.
func RandomUUID() UUID {
	var u UUID
	_, _ = rand.Read(u[:])
	u[6] = u[6]&0x0f | 0x40
	u[8] = u[8]&0x3f | 0x80
	return u
}

// Version is the UUID's version: 1 for a timeuuid.
func (u UUID) Version() int { return int(u[6] >> 4) }

// gregorianOffset is the 100 ns intervals between 1582-10-15 and 1970-01-01.
const gregorianOffset = 0x01b21dd213814000

// Time is a version 1 UUID's time.
func (u UUID) Time() time.Time {
	t := uint64(binary.BigEndian.Uint32(u[0:4])) | uint64(binary.BigEndian.Uint16(u[4:6]))<<32 | uint64(binary.BigEndian.Uint16(u[6:8])&0x0fff)<<48
	ticks := int64(t - gregorianOffset)
	return time.Unix(ticks/1e7, ticks%1e7*100).UTC()
}

var timeUUID struct {
	sync.Mutex
	last uint64
	node [8]byte
}

// TimeUUID returns a version 1 UUID for t, with a random node and clock
// sequence; successive calls for the same instant still differ.
func TimeUUID(t time.Time) UUID {
	ticks := uint64(t.UnixNano()/100) + gregorianOffset
	timeUUID.Lock()
	if timeUUID.node == [8]byte{} {
		_, _ = rand.Read(timeUUID.node[:])
		timeUUID.node[2] |= 0x01 // a multicast node: not a real MAC address
	}
	if ticks <= timeUUID.last && t.Sub(time.Now()).Abs() < time.Second {
		ticks = timeUUID.last + 1
	}
	if ticks > timeUUID.last {
		timeUUID.last = ticks
	}
	node := timeUUID.node
	timeUUID.Unlock()
	return timeUUIDAt(ticks, node)
}

// MinTimeUUID is the smallest timeuuid of t: one that sorts before every
// other of the same instant, for a range on a timeuuid column.
func MinTimeUUID(t time.Time) UUID {
	return timeUUIDAt(uint64(t.UnixNano()/100)+gregorianOffset, [8]byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80})
}

// MaxTimeUUID is the largest timeuuid of t.
func MaxTimeUUID(t time.Time) UUID {
	return timeUUIDAt(uint64(t.UnixNano()/100)+gregorianOffset, [8]byte{0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f})
}

func timeUUIDAt(ticks uint64, tail [8]byte) UUID {
	var u UUID
	binary.BigEndian.PutUint32(u[0:4], uint32(ticks))
	binary.BigEndian.PutUint16(u[4:6], uint16(ticks>>32))
	binary.BigEndian.PutUint16(u[6:8], uint16(ticks>>48)&0x0fff|0x1000)
	copy(u[8:], tail[:])
	u[8] = u[8]&0x3f | 0x80
	return u
}
