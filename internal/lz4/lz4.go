// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package lz4 is the LZ4 block format: the sequences of literals and
// matches, with no frame around them, as ClickHouse and Cassandra send it.
package lz4

import (
	"encoding/binary"
	"errors"
)

// ErrMalformed is a block that does not decode.
var ErrMalformed = errors.New("lz4: malformed block")

// Decode decodes src into dst, which must be exactly as long as the block
// decodes to.
func Decode(dst, src []byte) error {
	d := 0
	for i := 0; i < len(src); {
		token := src[i]
		i++
		lit := int(token >> 4)
		if lit == 15 {
			for {
				if i >= len(src) {
					return ErrMalformed
				}
				c := src[i]
				i++
				lit += int(c)
				if c != 255 {
					break
				}
			}
		}
		if lit > len(src)-i || lit > len(dst)-d {
			return ErrMalformed
		}
		d += copy(dst[d:], src[i:i+lit])
		i += lit
		if i == len(src) {
			break // the last sequence has literals only
		}
		if i+2 > len(src) {
			return ErrMalformed
		}
		offset := int(binary.LittleEndian.Uint16(src[i:]))
		i += 2
		ml := int(token & 15)
		if ml == 15 {
			for {
				if i >= len(src) {
					return ErrMalformed
				}
				c := src[i]
				i++
				ml += int(c)
				if c != 255 {
					break
				}
			}
		}
		ml += 4
		if offset == 0 || offset > d || ml > len(dst)-d {
			return ErrMalformed
		}
		from := d - offset
		if offset >= ml {
			d += copy(dst[d:], dst[from:from+ml])
			continue
		}
		for k := range ml { // overlapping: a run
			dst[d+k] = dst[from+k]
		}
		d += ml
	}
	if d != len(dst) {
		return ErrMalformed
	}
	return nil
}

// CompressBound is the most a block of n bytes can take compressed.
func CompressBound(n int) int { return n + n/255 + 16 }

const (
	hashLog   = 14
	minMatch  = 4
	lastLits  = 5  // the last bytes of a block are always literals
	matchStop = 12 // no match starts closer to the end than this
	maxOffset = 65535
)

// Encode appends src's LZ4 block to dst: a greedy match finder over a hash
// table of 4-byte sequences, as LZ4's fast mode is.
func Encode(dst, src []byte) []byte {
	n := len(src)
	anchor := 0
	if n >= matchStop+1 {
		var table [1 << hashLog]int32 // position + 1, 0 for none
		limit := n - matchStop
		for i := 0; i < limit; {
			seq := binary.LittleEndian.Uint32(src[i:])
			h := seq * 2654435761 >> (32 - hashLog)
			ref := int(table[h]) - 1
			table[h] = int32(i + 1)
			if ref < 0 || i-ref > maxOffset || binary.LittleEndian.Uint32(src[ref:]) != seq {
				i++
				continue
			}
			// Back over what precedes both, then on as far as they agree.
			for i > anchor && ref > 0 && src[i-1] == src[ref-1] {
				i--
				ref--
			}
			ml := minMatch
			for i+ml < n-lastLits && src[i+ml] == src[ref+ml] {
				ml++
			}
			dst = sequence(dst, src[anchor:i], i-ref, ml)
			i += ml
			anchor = i
		}
	}
	return sequence(dst, src[anchor:], 0, 0)
}

// sequence appends literals and a match; a match length of 0 is the last
// sequence, which has none.
func sequence(dst, lits []byte, offset, ml int) []byte {
	token := byte(min(len(lits), 15)) << 4
	if ml > 0 {
		token |= byte(min(ml-minMatch, 15))
	}
	dst = append(dst, token)
	if len(lits) >= 15 {
		dst = appendLength(dst, len(lits)-15)
	}
	dst = append(dst, lits...)
	if ml == 0 {
		return dst
	}
	dst = binary.LittleEndian.AppendUint16(dst, uint16(offset))
	if ml-minMatch >= 15 {
		dst = appendLength(dst, ml-minMatch-15)
	}
	return dst
}

func appendLength(dst []byte, n int) []byte {
	for n >= 255 {
		dst = append(dst, 255)
		n -= 255
	}
	return append(dst, byte(n))
}
