// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"context"
	"sync"
	"sync/atomic"

	pb "github.com/cockroachdb/pebble/v2"
)

// Snapshot is the store as it was at one moment: reads through it see no
// later write. It is safe for use by many goroutines, and must be closed;
// it keeps the versions it can see from being compacted away until then.
type Snapshot struct {
	s     *pb.Snapshot
	owner *atomic.Int64

	mu      sync.RWMutex
	closed  bool
	handles atomic.Int64
}

// NewSnapshot takes a Snapshot. The DB cannot be closed until it is closed.
func (d *DB) NewSnapshot(ctx context.Context) (*Snapshot, error) {
	if err := d.enter(ctx); err != nil {
		return nil, err
	}
	defer d.leave()
	d.handles.Add(1)
	return &Snapshot{s: d.db.NewSnapshot(), owner: &d.handles}, nil
}

func (s *Snapshot) enter(ctx context.Context) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return ErrClosed
	}
	return nil
}

func (s *Snapshot) leave() { s.mu.RUnlock() }

// Close releases the snapshot, once the calls in flight end. It returns
// ErrOpenHandles, and stays open, while an Iterator taken from it is open.
// Closing again returns nil.
func (s *Snapshot) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	if s.handles.Load() != 0 {
		return ErrOpenHandles
	}
	s.closed = true
	err := s.s.Close()
	s.owner.Add(-1)
	return err
}

// Get returns a copy of key's value as of the snapshot, or ErrNotFound.
func (s *Snapshot) Get(ctx context.Context, key []byte) ([]byte, error) {
	if err := s.enter(ctx); err != nil {
		return nil, err
	}
	defer s.leave()
	return get(s.s, nil, key, true)
}

// AppendGet appends key's value as of the snapshot to dst, as DB.AppendGet.
func (s *Snapshot) AppendGet(ctx context.Context, dst, key []byte) ([]byte, error) {
	if err := s.enter(ctx); err != nil {
		return dst, err
	}
	defer s.leave()
	v, err := get(s.s, dst, key, false)
	if err != nil {
		return dst, err
	}
	return v, nil
}

// GetFunc calls fn with key's value as of the snapshot, as DB.GetFunc.
func (s *Snapshot) GetFunc(ctx context.Context, key []byte, fn func(value []byte) error) error {
	if err := s.enter(ctx); err != nil {
		return err
	}
	defer s.leave()
	return getFunc(s.s, key, fn)
}

// Has reports whether the snapshot holds key.
func (s *Snapshot) Has(ctx context.Context, key []byte) (bool, error) {
	if err := s.enter(ctx); err != nil {
		return false, err
	}
	defer s.leave()
	return has(s.s, key)
}

// Scan reads r as of the snapshot, as DB.Scan.
func (s *Snapshot) Scan(ctx context.Context, r Range, fn func(key, value []byte) error) error {
	if err := s.enter(ctx); err != nil {
		return err
	}
	defer s.leave()
	return scan(ctx, s.s, &r, fn)
}

// NewIterator opens an Iterator over r as of the snapshot. The snapshot
// cannot be closed until it is.
func (s *Snapshot) NewIterator(ctx context.Context, r Range) (*Iterator, error) {
	if err := s.enter(ctx); err != nil {
		return nil, err
	}
	defer s.leave()
	return newIterator(s.s, &r, &s.handles)
}
