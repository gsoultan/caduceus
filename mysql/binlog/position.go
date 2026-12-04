// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import (
	"errors"
	"strconv"
	"strings"
)

// Position is a place in the server's binary logs: a file and the offset of
// an event in it.
type Position struct {
	File string
	Pos  uint64
}

// String formats the position as file:offset, which ParsePosition reads.
func (p Position) String() string { return p.File + ":" + strconv.FormatUint(p.Pos, 10) }

// IsZero reports whether p names no position.
func (p Position) IsZero() bool { return p.File == "" && p.Pos == 0 }

// ParsePosition reads file:offset.
func ParsePosition(s string) (Position, error) {
	i := strings.LastIndexByte(s, ':')
	if i <= 0 {
		return Position{}, errPositionFormat
	}
	pos, err := strconv.ParseUint(s[i+1:], 10, 64)
	if err != nil {
		return Position{}, errPositionFormat
	}
	return Position{File: s[:i], Pos: pos}, nil
}

var errPositionFormat = errors.New("caduceus/binlog: position must be file:offset")
