// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"bytes"
	"context"
	"io"
	"sync"
	"sync/atomic"

	pb "github.com/cockroachdb/pebble/v2"
)

// DB is an open Pebble store. It is safe for use by many goroutines.
type DB struct {
	db       *pb.DB
	fsCloser io.Closer
	write    *pb.WriteOptions

	// mu is held for reading by every call for its length, and for writing
	// by Close: Pebble panics on a call after Close, so Close waits for the
	// calls in flight and the ones after it see closed.
	mu     sync.RWMutex
	closed bool
	// handles counts the open Iterators, Snapshots and Batches, which Pebble
	// cannot be closed under.
	handles atomic.Int64
}

// Open parses connString, as ParseConfig does, and opens the store.
func Open(ctx context.Context, connString string) (*DB, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	return NewDB(ctx, config)
}

// NewDB opens the store config describes.
func NewDB(ctx context.Context, config *Config) (*DB, error) {
	if err := ctxErr(ctx); err != nil {
		return nil, err
	}
	opts, fsCloser, err := config.options()
	if err != nil {
		return nil, err
	}
	dir := config.Dir
	if config.InMemory {
		dir = ""
	} else if err := checkFormat(dir); err != nil {
		if fsCloser != nil {
			fsCloser.Close()
		}
		return nil, err
	}
	db, err := pb.Open(dir, opts)
	if err != nil {
		if fsCloser != nil {
			fsCloser.Close()
		}
		return nil, err
	}
	d := &DB{db: db, fsCloser: fsCloser, write: pb.Sync}
	if config.NoSync {
		d.write = pb.NoSync
	}
	return d, nil
}

func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

// enter starts a call: it fails if ctx is done or the DB closed, and
// otherwise holds the DB open until leave.
func (d *DB) enter(ctx context.Context) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return ErrClosed
	}
	return nil
}

func (d *DB) leave() { d.mu.RUnlock() }

// Close waits for the calls in flight, then flushes and closes the store. It
// returns ErrOpenHandles, and leaves the DB open, while an Iterator, Snapshot
// or Batch is open. Closing again returns nil.
func (d *DB) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	if d.handles.Load() != 0 {
		return ErrOpenHandles
	}
	d.closed = true
	err := d.db.Close()
	if d.fsCloser != nil {
		d.fsCloser.Close()
	}
	return err
}

// Ping reports whether the DB is open.
func (d *DB) Ping(ctx context.Context) error {
	if err := d.enter(ctx); err != nil {
		return err
	}
	d.leave()
	return nil
}

// Get returns a copy of key's value, or ErrNotFound.
func (d *DB) Get(ctx context.Context, key []byte) ([]byte, error) {
	if err := d.enter(ctx); err != nil {
		return nil, err
	}
	defer d.leave()
	return get(d.db, nil, key, true)
}

// AppendGet appends key's value to dst and returns the extended slice, or dst
// and ErrNotFound. With room in dst it allocates nothing.
func (d *DB) AppendGet(ctx context.Context, dst, key []byte) ([]byte, error) {
	if err := d.enter(ctx); err != nil {
		return dst, err
	}
	defer d.leave()
	v, err := get(d.db, dst, key, false)
	if err != nil {
		return dst, err
	}
	return v, nil
}

// GetFunc calls fn with key's value, which is valid only until fn returns,
// and returns what fn does, or ErrNotFound without calling it.
func (d *DB) GetFunc(ctx context.Context, key []byte, fn func(value []byte) error) error {
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	return getFunc(d.db, key, fn)
}

// Has reports whether the store holds key.
func (d *DB) Has(ctx context.Context, key []byte) (bool, error) {
	if err := d.enter(ctx); err != nil {
		return false, err
	}
	defer d.leave()
	return has(d.db, key)
}

// Set stores value under key. Both may be changed once Set returns.
func (d *DB) Set(ctx context.Context, key, value []byte) error {
	if !fits(0, key, value) {
		return ErrTooLarge
	}
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	return d.db.Set(key, value, d.write)
}

// Delete removes key; deleting a key that is not there is not an error.
func (d *DB) Delete(ctx context.Context, key []byte) error {
	if !fits(0, key, nil) {
		return ErrTooLarge
	}
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	return d.db.Delete(key, d.write)
}

// DeleteRange removes every key from start up to, not including, end. An
// empty range is nothing to do.
func (d *DB) DeleteRange(ctx context.Context, start, end []byte) error {
	if bytes.Compare(start, end) >= 0 {
		return nil
	}
	if !fits(0, start, end) {
		return ErrTooLarge
	}
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	return d.db.DeleteRange(start, end, d.write)
}

// Flush writes the memtable out to a table on disk and waits for it.
func (d *DB) Flush(ctx context.Context) error {
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	return d.db.Flush()
}

// Compact compacts the keys from start up to, not including, end, to reclaim
// the space deleted and overwritten values hold; ctx can stop it. An empty
// range is nothing to do.
func (d *DB) Compact(ctx context.Context, start, end []byte) error {
	if bytes.Compare(start, end) >= 0 {
		return nil
	}
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	if ctx == nil {
		ctx = context.Background()
	}
	return d.db.Compact(ctx, start, end, true)
}

// Checkpoint writes a consistent copy of the store to dir, which must not
// exist, hard-linking the table files where it can: a cheap, online backup
// that Open can read.
func (d *DB) Checkpoint(ctx context.Context, dir string) error {
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	return d.db.Checkpoint(dir, pb.WithFlushedWAL())
}

// Metrics returns Pebble's metrics: the levels, the caches, compactions and
// the space used.
func (d *DB) Metrics(ctx context.Context) (*pb.Metrics, error) {
	if err := d.enter(ctx); err != nil {
		return nil, err
	}
	defer d.leave()
	return d.db.Metrics(), nil
}

// get reads key from r, appending its value to dst, or to a new slice of its
// own length if fresh is set.
func get(r pb.Reader, dst, key []byte, fresh bool) ([]byte, error) {
	v, closer, err := r.Get(key)
	if err != nil {
		return nil, err
	}
	if fresh {
		dst = make([]byte, 0, len(v))
	}
	dst = append(dst, v...)
	return dst, closer.Close()
}

func getFunc(r pb.Reader, key []byte, fn func([]byte) error) (err error) {
	v, closer, err := r.Get(key)
	if err != nil {
		return err
	}
	// Closed even if fn panics, or the value's read state stays pinned.
	defer func() {
		if cerr := closer.Close(); err == nil {
			err = cerr
		}
	}()
	return fn(v)
}

func has(r pb.Reader, key []byte) (bool, error) {
	_, closer, err := r.Get(key)
	if err == pb.ErrNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, closer.Close()
}
