// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"encoding/binary"

	"github.com/gsoultan/caduceus/internal/lz4"
)

// A compressed frame's body is, in version 4 of the protocol, its length
// uncompressed as a big-endian int, then the LZ4 block.

// decompressBody decompresses a frame's body.
func decompressBody(b []byte) ([]byte, error) {
	if len(b) == 0 {
		return b, nil
	}
	if len(b) < 4 {
		return nil, errMalformed
	}
	n := binary.BigEndian.Uint32(b)
	if n > maxFrameBody {
		return nil, errMalformed
	}
	// An LZ4 block grows at most 255 times as it decodes; a claim past that
	// is false, and would allocate for nothing.
	if uint64(n) > 255*uint64(len(b))+16 {
		return nil, errMalformed
	}
	out := make([]byte, n)
	if err := lz4.Decode(out, b[4:]); err != nil {
		return nil, errMalformed
	}
	return out, nil
}

// compressBody appends body compressed to dst.
func compressBody(dst, body []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(body)))
	return lz4.Encode(dst, body)
}

func lz4Bound(n int) int { return lz4.CompressBound(n) }
