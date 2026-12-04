// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"encoding/binary"
	"math/bits"
)

// murmur3Token is Murmur3Partitioner's token of a partition key: the first
// half of MurmurHash3_x64_128 with seed 0, as Cassandra computes it, which
// sign-extends the bytes of the tail.
func murmur3Token(data []byte) int64 {
	const c1, c2 = 0x87c37b91114253d5, 0x4cf5ad432745937f
	var h1, h2 uint64
	n := len(data)
	nblocks := n / 16
	for i := range nblocks {
		k1 := binary.LittleEndian.Uint64(data[i*16:])
		k2 := binary.LittleEndian.Uint64(data[i*16+8:])
		k1 *= c1
		k1 = bits.RotateLeft64(k1, 31)
		k1 *= c2
		h1 ^= k1
		h1 = bits.RotateLeft64(h1, 27)
		h1 += h2
		h1 = h1*5 + 0x52dce729
		k2 *= c2
		k2 = bits.RotateLeft64(k2, 33)
		k2 *= c1
		h2 ^= k2
		h2 = bits.RotateLeft64(h2, 31)
		h2 += h1
		h2 = h2*5 + 0x38495ab5
	}
	tail := data[nblocks*16:]
	// Java's bytes are signed: each is sign-extended before the shift.
	sx := func(i int) uint64 { return uint64(int64(int8(tail[i]))) }
	var k1, k2 uint64
	switch len(tail) {
	case 15:
		k2 ^= sx(14) << 48
		fallthrough
	case 14:
		k2 ^= sx(13) << 40
		fallthrough
	case 13:
		k2 ^= sx(12) << 32
		fallthrough
	case 12:
		k2 ^= sx(11) << 24
		fallthrough
	case 11:
		k2 ^= sx(10) << 16
		fallthrough
	case 10:
		k2 ^= sx(9) << 8
		fallthrough
	case 9:
		k2 ^= sx(8)
		k2 *= c2
		k2 = bits.RotateLeft64(k2, 33)
		k2 *= c1
		h2 ^= k2
		fallthrough
	case 8:
		k1 ^= sx(7) << 56
		fallthrough
	case 7:
		k1 ^= sx(6) << 48
		fallthrough
	case 6:
		k1 ^= sx(5) << 40
		fallthrough
	case 5:
		k1 ^= sx(4) << 32
		fallthrough
	case 4:
		k1 ^= sx(3) << 24
		fallthrough
	case 3:
		k1 ^= sx(2) << 16
		fallthrough
	case 2:
		k1 ^= sx(1) << 8
		fallthrough
	case 1:
		k1 ^= sx(0)
		k1 *= c1
		k1 = bits.RotateLeft64(k1, 31)
		k1 *= c2
		h1 ^= k1
	}
	h1 ^= uint64(n)
	h2 ^= uint64(n)
	h1 += h2
	h2 += h1
	h1 = fmix64(h1)
	h2 = fmix64(h2)
	h1 += h2
	token := int64(h1)
	// Long.MIN_VALUE is not a valid token; Cassandra maps it to MAX_VALUE.
	if token == -1<<63 {
		return 1<<63 - 1
	}
	return token
}

func fmix64(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	k ^= k >> 33
	return k
}
