// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"

	pb "github.com/cockroachdb/pebble/v2"
)

// Range picks keys to read, in order. Every field is optional: the zero Range
// is every key.
type Range struct {
	// Lower is the first key, inclusive; Upper is the last, exclusive.
	Lower, Upper []byte
	// Prefix, if set, keeps only keys that start with it, within Lower and
	// Upper.
	Prefix []byte
	// Reverse reads from the last key down.
	Reverse bool
	// Limit, if positive, stops after that many keys.
	Limit int
}

// ErrStop, returned by a Scan's fn, ends the scan without an error.
var ErrStop = errors.New("pebble: stop")

// ctxCheckEvery is how many keys a scan reads between looks at its context.
const ctxCheckEvery = 256

// iterState holds what an iterator points into until it is closed: its
// options and the bound a prefix makes. They are pooled, so a scan allocates
// nothing.
type iterState struct {
	opts  pb.IterOptions
	upper []byte
}

var iterStates = sync.Pool{New: func() any { return &iterState{upper: make([]byte, 0, 64)} }}

func (s *iterState) release() {
	s.opts = pb.IterOptions{}
	if cap(s.upper) > 4<<10 {
		s.upper = make([]byte, 0, 64)
	}
	iterStates.Put(s)
}

// bounds sets the options' bounds for r, and reports false if no key can be
// in it.
func (s *iterState) bounds(r *Range) bool {
	lower, upper := r.Lower, r.Upper
	if len(r.Prefix) > 0 {
		if bytes.Compare(r.Prefix, lower) > 0 {
			lower = r.Prefix
		}
		// The prefix's successor: its last byte that is not 0xff, plus one,
		// with what follows cut. A prefix of 0xff alone has none.
		end := len(r.Prefix)
		for end > 0 && r.Prefix[end-1] == 0xff {
			end--
		}
		if end > 0 {
			s.upper = append(s.upper[:0], r.Prefix[:end]...)
			s.upper[end-1]++
			if upper == nil || bytes.Compare(s.upper, upper) < 0 {
				upper = s.upper
			}
		}
	}
	if upper != nil && bytes.Compare(lower, upper) >= 0 {
		return false
	}
	s.opts.LowerBound, s.opts.UpperBound = lower, upper
	return true
}

// scan runs fn on each key of r that rd holds.
func scan(ctx context.Context, rd pb.Reader, r *Range, fn func(key, value []byte) error) (err error) {
	st := iterStates.Get().(*iterState)
	defer st.release()
	if !st.bounds(r) {
		return nil
	}
	it, err := rd.NewIter(&st.opts)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := it.Close(); err == nil {
			err = cerr
		}
	}()
	var ok bool
	if r.Reverse {
		ok = it.Last()
	} else {
		ok = it.First()
	}
	for n := 1; ok; n++ {
		v, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		if err := fn(it.Key(), v); err != nil {
			if errors.Is(err, ErrStop) {
				return nil
			}
			return err
		}
		if n == r.Limit {
			return nil
		}
		if ctx != nil && n%ctxCheckEvery == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if r.Reverse {
			ok = it.Prev()
		} else {
			ok = it.Next()
		}
	}
	return it.Error()
}

// Iterator walks a Range:
//
//	it, err := db.NewIterator(ctx, pebble.Range{Prefix: []byte("user:")})
//	if err != nil {
//		return err
//	}
//	defer it.Close()
//	for it.Next() {
//		use(it.Key(), it.Value())
//	}
//	return it.Err()
//
// Key and Value are valid until the next call to Next, Seek or Close. An
// Iterator is for one goroutine at a time; Close is safe to call again, and
// after it Next reports false.
//
// An Iterator reads the store as it was when it was opened.
type Iterator struct {
	it      *pb.Iterator
	st      *iterState
	owner   *atomic.Int64 // the open handles it counts in
	reverse bool
	limit   int
	n       int
	// seek is what Seek asked for, until Next takes it; started is whether
	// the first Next has positioned it.
	seek    []byte
	seeking bool
	started bool
	valid   bool
	value   []byte
	err     error
}

func newIterator(rd pb.Reader, r *Range, owner *atomic.Int64) (*Iterator, error) {
	st := iterStates.Get().(*iterState)
	i := &Iterator{st: st, reverse: r.Reverse, limit: r.Limit}
	if !st.bounds(r) {
		// Nothing can be in it: an iterator over nothing, holding nothing.
		st.release()
		i.st = nil
		return i, nil
	}
	it, err := rd.NewIter(&st.opts)
	if err != nil {
		st.release()
		return nil, err
	}
	i.it, i.owner = it, owner
	owner.Add(1)
	return i, nil
}

// Next moves to the next key and reports whether there is one.
func (i *Iterator) Next() bool {
	if i.it == nil || i.err != nil {
		return false
	}
	if i.limit > 0 && i.n >= i.limit {
		i.valid = false
		return false
	}
	switch {
	case i.seeking:
		i.seeking = false
		if i.reverse {
			// seek has a zero byte appended: the last key before it is the
			// last at or before the key asked for.
			i.valid = i.it.SeekLT(i.seek)
		} else {
			i.valid = i.it.SeekGE(i.seek)
		}
	case !i.started:
		if i.reverse {
			i.valid = i.it.Last()
		} else {
			i.valid = i.it.First()
		}
	case i.reverse:
		i.valid = i.it.Prev()
	default:
		i.valid = i.it.Next()
	}
	i.started = true
	if !i.valid {
		i.value = nil
		i.err = i.it.Error()
		return false
	}
	i.value, i.err = i.it.ValueAndErr()
	if i.err != nil {
		i.valid = false
		return false
	}
	i.n++
	return true
}

// Seek makes the next Next land on the first key at or after key, or, in
// reverse, the last key at or before it, within the Range. It does not reset
// the Limit's count.
func (i *Iterator) Seek(key []byte) {
	if i.it == nil {
		return
	}
	i.seek = append(i.seek[:0], key...)
	if i.reverse {
		i.seek = append(i.seek, 0)
	}
	i.seeking, i.valid, i.value = true, false, nil
}

// Key returns the current key, or nil.
func (i *Iterator) Key() []byte {
	if !i.valid {
		return nil
	}
	return i.it.Key()
}

// Value returns the current value, or nil.
func (i *Iterator) Value() []byte {
	if !i.valid {
		return nil
	}
	return i.value
}

// Err returns what stopped the iterator, other than reaching the end.
func (i *Iterator) Err() error { return i.err }

// Close releases the iterator. Closing again returns nil.
func (i *Iterator) Close() error {
	if i.it == nil {
		return nil
	}
	err := i.it.Close()
	i.it, i.valid, i.value = nil, false, nil
	i.st.release()
	i.st = nil
	i.owner.Add(-1)
	return err
}

// Scan calls fn on each key of r in order, with the key and value valid
// until fn returns, and stops at the end, at r.Limit, or at fn's first error,
// which it returns; ErrStop ends it with nil. It allocates nothing.
func (d *DB) Scan(ctx context.Context, r Range, fn func(key, value []byte) error) error {
	if err := d.enter(ctx); err != nil {
		return err
	}
	defer d.leave()
	return scan(ctx, d.db, &r, fn)
}

// NewIterator opens an Iterator over r. It must be closed, and the DB
// cannot be closed until it is.
func (d *DB) NewIterator(ctx context.Context, r Range) (*Iterator, error) {
	if err := d.enter(ctx); err != nil {
		return nil, err
	}
	defer d.leave()
	return newIterator(d.db, &r, &d.handles)
}
