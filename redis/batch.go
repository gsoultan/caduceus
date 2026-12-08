// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"context"
	"errors"
)

// Batch gathers commands to send in one round trip with Client.Exec, as
// Pipeline does, but encodes each as it is added, so that a batch built
// again and again, after Reset, allocates nothing for its commands. String
// arguments added with Strings are not boxed at all.
//
// A Batch is not safe for concurrent use.
type Batch struct {
	buf []byte
	n   int
	// dedicated is a command among them that needs a connection of its
	// own.
	dedicated bool
	err       error
}

// Do adds a command, its arguments as Conn.Do takes them.
func (b *Batch) Do(args ...any) {
	if b.err != nil {
		return
	}
	if len(args) == 0 {
		b.err = errors.New("redis: an empty command")
		return
	}
	start := len(b.buf)
	var err error
	if b.buf, err = appendCommand(b.buf, args); err != nil {
		b.buf, b.err = b.buf[:start], err
		return
	}
	b.dedicated = b.dedicated || dedicated(args)
	b.n++
}

// Strings adds a command whose arguments are all strings.
func (b *Batch) Strings(args ...string) {
	if b.err != nil {
		return
	}
	if len(args) == 0 {
		b.err = errors.New("redis: an empty command")
		return
	}
	b.buf = appendStrings(b.buf, args...)
	b.dedicated = b.dedicated || dedicatedName(args[0])
	b.n++
}

// Len is how many commands the batch holds.
func (b *Batch) Len() int { return b.n }

// Reset empties the batch, keeping its buffer.
func (b *Batch) Reset() {
	b.buf, b.n, b.dedicated, b.err = b.buf[:0], 0, false, nil
	if cap(b.buf) > 1<<20 {
		b.buf = nil
	}
}

// Exec runs a batch's commands in one round trip and returns their replies,
// a command's error reply as its *Error, as Pipeline does. An argument the
// batch could not encode is returned without anything sent. The batch is
// left as it was, to Reset or run again.
func (c *Client) Exec(ctx context.Context, b *Batch) ([]any, error) {
	if b.err != nil {
		return nil, b.err
	}
	if b.n == 0 {
		return nil, nil
	}
	replies, rep, err := c.call(ctx, !b.dedicated, b.n, func(out []byte) ([]byte, error) { return append(out, b.buf...), nil }, nil)
	if err == nil && b.n == 1 {
		replies = []any{rep.v}
	}
	return replies, err
}
