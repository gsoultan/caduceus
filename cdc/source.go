// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cdc

import (
	"context"
	"errors"
)

// Position is where a source has got to, as text: what to store, and what to
// hand back to the same source to resume. Its form is the source's own.
type Position string

// Source reads changes from one database.
type Source interface {
	// Next waits for the next change and returns it. An error ends the
	// source: a context that ends, the server going away, or a change the
	// source cannot read. Calling Next again after one is ErrClosed or the
	// same error.
	Next(ctx context.Context) (Change, error)
	// Close stops reading and releases the connection; it is safe to call
	// more than once.
	Close(ctx context.Context) error
}

// Acker is a Source whose server keeps the reader's progress and holds the
// log back until told: Ack says that every change up to and including the one
// that carried pos is handled, and the server may let it go.
type Acker interface {
	Ack(ctx context.Context, pos Position) error
}

// ErrClosed is returned by Next after Close.
var ErrClosed = errors.New("cdc: source closed")
