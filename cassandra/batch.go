// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// BatchType is a batch's kind.
type BatchType byte

// The kinds of batch.
const (
	LoggedBatch   BatchType = 0
	UnloggedBatch BatchType = 1
	CounterBatch  BatchType = 2
)

// Batch is statements that run together.
type Batch struct {
	Type    BatchType
	entries []batchEntry
}

type batchEntry struct {
	cql  string
	args []any
}

// Add appends a statement and its arguments.
func (b *Batch) Add(cql string, args ...any) *Batch {
	b.entries = append(b.entries, batchEntry{cql: cql, args: args})
	return b
}

// Len is the number of statements.
func (b *Batch) Len() int { return len(b.entries) }

// ExecBatch runs a batch. Options among opts set its consistency, serial
// consistency and timestamp; a logged batch is retried on another node
// only when marked Idempotent. A statement with arguments is prepared.
// The batch goes to a replica of its first statement's partition.
func (s *Session) ExecBatch(ctx context.Context, b *Batch, opts ...QueryOption) error {
	if len(b.entries) == 0 {
		return errors.New("cassandra: empty batch")
	}
	_, o := s.options(nil)
	for _, opt := range opts {
		opt.apply(&o)
	}
	var rt *route
	if e := b.entries[0]; !s.config.DisableTokenAware {
		args, _ := s.options(e.args)
		rt = s.routeFor(e.cql, args)
	}
	routed := rt != nil
	var lastErr error
	for tried := 0; ; tried++ {
		hosts := s.candidates(rt)
		if tried >= len(hosts) {
			if lastErr == nil {
				lastErr = ErrNoHosts
			}
			return lastErr
		}
		h := hosts[tried].h
		c, err := s.conn(ctx, hosts[tried])
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			lastErr = err
			continue
		}
		start := time.Now()
		learnt, err := s.batchOn(ctx, c, b, &o)
		if s.config.Tracer != nil {
			s.config.Tracer.TraceQuery(c.addr, "BATCH", time.Since(start), err)
		}
		if learnt != nil && !routed {
			rt, routed = learnt, true
		}
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var ce *connError
		var se *Error
		switch {
		case errors.As(err, &ce):
			h.markDown()
			if ce.written && !o.idempotent {
				return err
			}
		case errors.As(err, &se) && (se.Code == ErrCodeOverloaded || se.Code == ErrCodeBootstrapping):
		default:
			return err
		}
		lastErr = err
	}
}

func (s *Session) batchOn(ctx context.Context, c *conn, b *Batch, o *queryOptions) (*route, error) {
	keyspace := s.Keyspace()
	if keyspace != "" && c.currentKeyspace() != keyspace {
		if err := c.use(ctx, keyspace); err != nil {
			return nil, err
		}
	}
	for attempt := 0; ; attempt++ {
		var w writer
		w.byte(byte(b.Type))
		w.short(uint16(len(b.entries)))
		var rt *route
		for i, e := range b.entries {
			args, _ := s.options(e.args)
			if len(args) == 0 {
				w.byte(0)
				w.longString(e.cql)
				w.short(0)
				continue
			}
			p, err := s.prepare(ctx, c, e.cql)
			if err != nil {
				return nil, err
			}
			values, err := bind(p, args)
			if err != nil {
				return nil, fmt.Errorf("cassandra: batch statement %d: %w", i+1, err)
			}
			if i == 0 {
				rt = routeOf(p, values)
			}
			w.byte(1)
			w.shortBytes(p.id)
			w.short(uint16(len(values)))
			for _, v := range values {
				if isUnset(v) {
					w.int(-2)
					continue
				}
				w.bytes(v)
			}
		}
		w.short(uint16(o.consistency))
		var flags byte
		if o.serialConsistency != 0 {
			flags |= 0x10
		}
		if o.hasTimestamp {
			flags |= 0x20
		}
		w.byte(flags)
		if o.serialConsistency != 0 {
			w.short(uint16(o.serialConsistency))
		}
		if o.hasTimestamp {
			w.long(o.timestamp)
		}
		f, err := c.roundTripFlags(ctx, o.flags(), opBatch, w.b)
		if c.tablets {
			s.learnTablet(rt, f.payload)
		}
		var se *Error
		if errors.As(err, &se) && se.Code == ErrCodeUnprepared && attempt == 0 {
			for _, e := range b.entries {
				c.forget(e.cql)
			}
			continue
		}
		if err != nil {
			return rt, err
		}
		_, err = parseResult(f)
		return rt, err
	}
}
