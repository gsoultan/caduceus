// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package cityhash is CityHash128 as of CityHash 1.0.2, the version
// ClickHouse checksums its compressed blocks with. Later versions of
// CityHash give other hashes.
package cityhash

import (
	"encoding/binary"
	"math/bits"
)

const (
	k0 uint64 = 0xc3a5c85c97cb3127
	k1 uint64 = 0xb492b66fbe98f273
	k2 uint64 = 0x9ae16a3b2f90404f
	k3 uint64 = 0xc949d7c7509e6557
)

// Hash is a 128-bit hash: Low, then High, as ClickHouse writes them.
type Hash struct{ Low, High uint64 }

func fetch64(b []byte) uint64 { return binary.LittleEndian.Uint64(b) }
func fetch32(b []byte) uint64 { return uint64(binary.LittleEndian.Uint32(b)) }

func rotate(v uint64, shift uint) uint64 {
	if shift == 0 {
		return v
	}
	return bits.RotateLeft64(v, -int(shift))
}

func rotateByAtLeast1(v uint64, shift uint) uint64 { return bits.RotateLeft64(v, -int(shift)) }

func shiftMix(v uint64) uint64 { return v ^ v>>47 }

func hash128to64(u, v uint64) uint64 {
	const mul uint64 = 0x9ddfea08eb382d69
	a := (u ^ v) * mul
	a ^= a >> 47
	b := (v ^ a) * mul
	b ^= b >> 47
	return b * mul
}

func hashLen16(u, v uint64) uint64 { return hash128to64(u, v) }

func hashLen0to16(s []byte) uint64 {
	n := uint64(len(s))
	switch {
	case n > 8:
		a := fetch64(s)
		b := fetch64(s[n-8:])
		return hashLen16(a, rotateByAtLeast1(b+n, uint(n))) ^ b
	case n >= 4:
		a := fetch32(s)
		return hashLen16(n+(a<<3), fetch32(s[n-4:]))
	case n > 0:
		a := uint64(s[0])
		b := uint64(s[n>>1])
		c := uint64(s[n-1])
		y := a + b<<8
		z := n + c<<2
		return shiftMix(y*k2^z*k3) * k2
	}
	return k2
}

func cityMurmur(s []byte, seed Hash) Hash {
	n := len(s)
	a, b := seed.Low, seed.High
	var c, d uint64
	l := n - 16
	if l <= 0 {
		a = shiftMix(a*k1) * k1
		c = b*k1 + hashLen0to16(s)
		if n >= 8 {
			d = shiftMix(a + fetch64(s))
		} else {
			d = shiftMix(a + c)
		}
	} else {
		c = hashLen16(fetch64(s[n-8:])+k1, a)
		d = hashLen16(b+uint64(n), c+fetch64(s[n-16:]))
		a += d
		for {
			a ^= shiftMix(fetch64(s)*k1) * k1
			a *= k1
			b ^= a
			c ^= shiftMix(fetch64(s[8:])*k1) * k1
			c *= k1
			d ^= c
			s = s[16:]
			l -= 16
			if l <= 0 {
				break
			}
		}
	}
	a = hashLen16(a, c)
	b = hashLen16(d, b)
	return Hash{a ^ b, hashLen16(b, a)}
}

func weakHashLen32WithSeeds(w, x, y, z, a, b uint64) (uint64, uint64) {
	a += w
	b = rotate(b+a+z, 21)
	c := a
	a += x
	a += y
	b += rotate(a, 44)
	return a + z, b + c
}

func weakHashLen32(s []byte, a, b uint64) (uint64, uint64) {
	return weakHashLen32WithSeeds(fetch64(s), fetch64(s[8:]), fetch64(s[16:]), fetch64(s[24:]), a, b)
}

func hash128WithSeed(s []byte, seed Hash) Hash {
	if len(s) < 128 {
		return cityMurmur(s, seed)
	}
	// s is the whole input; p walks it and n counts what is left.
	n := len(s)
	p := 0
	x, y := seed.Low, seed.High
	z := uint64(n) * k1
	var v, w [2]uint64
	v[0] = rotate(y^k1, 49)*k1 + fetch64(s)
	v[1] = rotate(v[0], 42)*k1 + fetch64(s[8:])
	w[0] = rotate(y+z, 35)*k1 + x
	w[1] = rotate(x+fetch64(s[88:]), 53) * k1
	for {
		for range 2 {
			x = rotate(x+y+v[0]+fetch64(s[p+16:]), 37) * k1
			y = rotate(y+v[1]+fetch64(s[p+48:]), 42) * k1
			x ^= w[1]
			y ^= v[0]
			z = rotate(z^w[0], 33)
			v[0], v[1] = weakHashLen32(s[p:], v[1]*k1, x+w[0])
			w[0], w[1] = weakHashLen32(s[p+32:], z+w[1], y)
			z, x = x, z
			p += 64
		}
		n -= 128
		if n < 128 {
			break
		}
	}
	y += rotate(w[0], 37)*k0 + z
	x += rotate(v[0]+z, 49) * k0
	for done := 0; done < n; {
		done += 32
		y = rotate(y-x, 42)*k0 + v[1]
		w[0] += fetch64(s[p+n-done+16:])
		x = rotate(x, 49)*k0 + w[0]
		w[0] += v[0]
		v[0], v[1] = weakHashLen32(s[p+n-done:], v[0], v[1])
	}
	x = hashLen16(x, v[0])
	y = hashLen16(y, w[0])
	return Hash{hashLen16(x+v[1], w[1]) + y, hashLen16(x+w[1], y+v[1])}
}

// Hash128 is CityHash128 of s.
func Hash128(s []byte) Hash {
	n := len(s)
	switch {
	case n >= 16:
		return hash128WithSeed(s[16:], Hash{fetch64(s) ^ k3, fetch64(s[8:])})
	case n >= 8:
		return hash128WithSeed(nil, Hash{fetch64(s) ^ uint64(n)*k0, fetch64(s[n-8:]) ^ k1})
	}
	return hash128WithSeed(s, Hash{k0, k1})
}
