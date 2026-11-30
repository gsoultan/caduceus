// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"encoding/binary"
	"fmt"
	"unicode/utf8"
)

// collation is the part of a column's collation that decides how its
// varchar and char bytes are read.
type collation struct {
	lcid   uint32
	flags  byte
	sortID byte
}

func parseCollation(b []byte) collation {
	v := binary.LittleEndian.Uint32(b)
	return collation{lcid: v & 0xfffff, flags: byte(v >> 20), sortID: b[4]}
}

// utf8 reports whether the collation is one of SQL Server 2019's _UTF8 ones.
func (c collation) utf8() bool { return c.flags&0x40 != 0 }

// codePage is the collation's code page, for the ones the driver reads; 0
// for any other.
func (c collation) codePage() int {
	switch {
	case c.utf8():
		return 65001
	case c.sortID >= 30 && c.sortID <= 34:
		return 437
	case c.sortID >= 40 && c.sortID <= 49:
		return 850
	case c.sortID != 0:
		return 1252
	}
	switch c.lcid & 0x3ff {
	case 0x03, 0x06, 0x07, 0x09, 0x0a, 0x0b, 0x0c, 0x0f, 0x10, 0x13, 0x14,
		0x16, 0x1d, 0x21, 0x2d, 0x36, 0x3e, 0x56:
		return 1252
	}
	return 0
}

// decodeChar reads varchar or char bytes into UTF-8.
func decodeChar(b []byte, coll collation) ([]byte, error) {
	if ascii(b) {
		return b, nil
	}
	switch coll.codePage() {
	case 65001:
		if !utf8.Valid(b) {
			return nil, fmt.Errorf("invalid UTF-8 in a _UTF8 column")
		}
		return b, nil
	case 1252:
		out := make([]byte, 0, len(b)+8)
		for _, ch := range b {
			out = utf8.AppendRune(out, cp1252(ch))
		}
		return out, nil
	}
	return nil, fmt.Errorf("varchar in code page of LCID 0x%x is not read by the driver; cast it to nvarchar", coll.lcid)
}

func ascii(b []byte) bool {
	for _, ch := range b {
		if ch >= 0x80 {
			return false
		}
	}
	return true
}

// cp1252High are Windows-1252's characters for 0x80 to 0x9f; the rest of the
// code page is Latin-1.
var cp1252High = [32]rune{
	0x20ac, 0x81, 0x201a, 0x0192, 0x201e, 0x2026, 0x2020, 0x2021,
	0x02c6, 0x2030, 0x0160, 0x2039, 0x0152, 0x8d, 0x017d, 0x8f,
	0x90, 0x2018, 0x2019, 0x201c, 0x201d, 0x2022, 0x2013, 0x2014,
	0x02dc, 0x2122, 0x0161, 0x203a, 0x0153, 0x9d, 0x017e, 0x0178,
}

func cp1252(ch byte) rune {
	if ch >= 0x80 && ch < 0xa0 {
		return cp1252High[ch-0x80]
	}
	return rune(ch)
}
