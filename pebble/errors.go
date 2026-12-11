// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"errors"
	"math"

	pb "github.com/cockroachdb/pebble/v2"
)

var (
	// ErrNotFound is returned for a key the store does not hold. It is
	// Pebble's own, so errors.Is matches either.
	ErrNotFound = pb.ErrNotFound
	// ErrClosed is returned by every call on a DB, Iterator, Snapshot or
	// Batch after it is closed.
	ErrClosed = errors.New("pebble: closed")
	// ErrOpenHandles is returned by DB.Close while an Iterator, Snapshot or
	// Batch taken from it is still open; the DB stays open.
	ErrOpenHandles = errors.New("pebble: iterators, snapshots or batches still open")
	// ErrTooLarge is returned for a write that would take a batch past
	// Pebble's limit of 4 GiB (2 GiB on 32-bit systems).
	ErrTooLarge = errors.New("pebble: batch too large")
	// ErrFormatTooOld is wrapped by the error NewDB returns for a store
	// written by Pebble v1 in a format older than Pebble v2 reads, which is
	// any store Pebble v1 made at its default format. Pebble v1 can move it
	// forward (RatchetFormatMajorVersion to its FormatNewest); this package
	// cannot, since it does not link Pebble v1.
	ErrFormatTooOld = errors.New("pebble: the store's format is older than this version of Pebble reads")
	// ErrInvalidConnString is wrapped by every error from ParseConfig.
	ErrInvalidConnString = errors.New("pebble: invalid connection string")
)

// maxBatch is what a batch must stay under: Pebble panics at
// min(MaxUint32, MaxInt) bytes.
const maxBatch = uint64(min(math.MaxUint32, math.MaxInt))

// recordOverhead bounds what a batch adds to a record's key and value: its
// kind and two varint lengths.
const recordOverhead = 1 + 2*5

// fits reports whether a record of key and value can be added to a batch
// that holds size bytes.
func fits(size int, key, value []byte) bool {
	return uint64(size)+uint64(len(key))+uint64(len(value))+recordOverhead < maxBatch
}
