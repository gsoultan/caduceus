// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"bytes"
	"context"

	pb "github.com/cockroachdb/pebble/v2"
)

// Batch gathers writes that Commit applies at once, atomically: all or
// none. Keys and values are copied in, so they may be changed once a call
// returns. A Batch is for one goroutine at a time and must be closed; it can
// be committed, filled and committed again until then, and its buffer is
// reused each time.
type Batch struct {
	d *DB
	b *pb.Batch
}

// NewBatch starts a Batch. The DB cannot be closed until it is closed.
func (d *DB) NewBatch(ctx context.Context) (*Batch, error) {
	if err := d.enter(ctx); err != nil {
		return nil, err
	}
	defer d.leave()
	d.handles.Add(1)
	return &Batch{d: d, b: d.db.NewBatch()}, nil
}

// Write runs fn on a new Batch and commits it if fn returns nil; it is
// closed either way.
func (d *DB) Write(ctx context.Context, fn func(*Batch) error) (err error) {
	b, err := d.NewBatch(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := b.Close(); err == nil {
			err = cerr
		}
	}()
	if err := fn(b); err != nil {
		return err
	}
	return b.Commit(ctx)
}

// Set adds a write of value under key.
func (b *Batch) Set(key, value []byte) error {
	if b.b == nil {
		return ErrClosed
	}
	if !fits(b.b.Len(), key, value) {
		return ErrTooLarge
	}
	return b.b.Set(key, value, nil)
}

// Delete adds a deletion of key.
func (b *Batch) Delete(key []byte) error {
	if b.b == nil {
		return ErrClosed
	}
	if !fits(b.b.Len(), key, nil) {
		return ErrTooLarge
	}
	return b.b.Delete(key, nil)
}

// DeleteRange adds a deletion of every key from start up to, not including,
// end. An empty range adds nothing.
func (b *Batch) DeleteRange(start, end []byte) error {
	if b.b == nil {
		return ErrClosed
	}
	if bytes.Compare(start, end) >= 0 {
		return nil
	}
	if !fits(b.b.Len(), start, end) {
		return ErrTooLarge
	}
	return b.b.DeleteRange(start, end, nil)
}

// Count returns how many writes the batch holds.
func (b *Batch) Count() int {
	if b.b == nil {
		return 0
	}
	return int(b.b.Count())
}

// Size returns the batch's size in bytes.
func (b *Batch) Size() int {
	if b.b == nil {
		return 0
	}
	return b.b.Len()
}

// Reset drops the writes not yet committed.
func (b *Batch) Reset() {
	if b.b != nil {
		b.b.Reset()
	}
}

// Commit applies the batch's writes and empties it for more. An empty batch
// is nothing to do.
func (b *Batch) Commit(ctx context.Context) error {
	if b.b == nil {
		return ErrClosed
	}
	if b.b.Empty() {
		return ctxErr(ctx)
	}
	if err := b.d.enter(ctx); err != nil {
		return err
	}
	defer b.d.leave()
	err := b.d.db.Apply(b.b, b.d.write)
	// Applied or refused, the batch is emptied: Pebble panics on applying
	// one twice.
	b.b.Reset()
	return err
}

// Close releases the batch, dropping writes not committed. Closing again
// returns nil.
func (b *Batch) Close() error {
	if b.b == nil {
		return nil
	}
	err := b.b.Close()
	b.b = nil
	b.d.handles.Add(-1)
	return err
}
