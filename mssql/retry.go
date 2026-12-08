// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// DefaultMaxRetries is how many times a Retrier with no MaxRetries runs a
// transaction again after a retryable error.
const DefaultMaxRetries = 5

// DefaultMaxBackoff is the longest a Retrier with no MaxBackoff waits before
// a retry.
const DefaultMaxBackoff = 2 * time.Second

// Beginner begins a transaction with options: a *Conn or a *Pool.
type Beginner interface {
	BeginTx(ctx context.Context, options TxOptions) (*Tx, error)
}

var (
	_ Beginner = (*Conn)(nil)
	_ Beginner = (*Pool)(nil)
)

// Retrier runs transactions again when SQL Server ends them for a reason
// that passes, as IsRetryable reports: most often a deadlock, error 1205,
// where the server picks one transaction as the victim and rolls it back so
// the other can finish. Each retry begins a new transaction, since the
// server has already rolled back the one before, and waits first, longer
// each time and with jitter, so that the transactions that met spread out
// instead of meeting again.
//
// The zero Retrier retries up to DefaultMaxRetries times, waiting at most
// DefaultMaxBackoff.
type Retrier struct {
	// MaxRetries bounds the retries; 0 means DefaultMaxRetries and a
	// negative number none at all.
	MaxRetries int
	// MaxBackoff bounds the wait before a retry; 0 means DefaultMaxBackoff.
	MaxBackoff time.Duration
	// OnRetry, if set, is called with each retryable error before the
	// retry it causes, with the number of retries so far, for logging.
	OnRetry func(retries int, err error)
}

// RetryTx runs fn in a transaction on db, again after each retryable error,
// as the zero Retrier does.
func RetryTx(ctx context.Context, db Beginner, options TxOptions, fn func(*Tx) error) error {
	return Retrier{}.RunTx(ctx, db, options, fn)
}

// RunTx begins a transaction on db, runs fn in it and commits, as
// Conn.BeginTxFunc does, and runs it all again when it fails with a
// retryable error. fn must be safe to run more than once: what it did in the
// database is rolled back before it runs again, but nothing it did
// elsewhere is.
//
// An error that is not retryable is returned as it is. After MaxRetries
// retries the last error is returned in a *RetryLimitError.
func (r Retrier) RunTx(ctx context.Context, db Beginner, options TxOptions, fn func(*Tx) error) error {
	return r.run(ctx, func() error {
		tx, err := db.BeginTx(ctx, options)
		if err != nil {
			return err
		}
		return runTx(ctx, tx, fn)
	})
}

// run calls attempt until it returns nil or an error not worth retrying.
func (r Retrier) run(ctx context.Context, attempt func() error) error {
	limit := r.MaxRetries
	if limit == 0 {
		limit = DefaultMaxRetries
	}
	ceiling := r.MaxBackoff
	if ceiling <= 0 {
		ceiling = DefaultMaxBackoff
	}
	for retries := 0; ; retries++ {
		err := attempt()
		if err == nil || !IsRetryable(err) {
			return err
		}
		if limit < 0 || retries >= limit {
			return &RetryLimitError{Retries: retries, Err: err}
		}
		if r.OnRetry != nil {
			r.OnRetry(retries, err)
		}
		if werr := wait(ctx, retries, ceiling); werr != nil {
			return errors.Join(err, werr)
		}
	}
}

// baseBackoff is the wait before the first retry, doubled for each after.
const baseBackoff = 50 * time.Millisecond

// wait waits before the retry after retries others: baseBackoff doubled
// each time up to ceiling, then between half of that and all of it. A
// deadlock victim retried at once would mostly meet the same transaction
// again.
func wait(ctx context.Context, retries int, ceiling time.Duration) error {
	d := ceiling
	if retries < 16 {
		d = min(ceiling, baseBackoff<<retries)
	}
	d = d/2 + rand.N(d/2+1)
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// RetryLimitError is a transaction still failing with a retryable error
// after Retries retries.
type RetryLimitError struct {
	Retries int
	Err     error
}

func (e *RetryLimitError) Error() string {
	return fmt.Sprintf("mssql: the transaction failed after %d retries: %v", e.Retries, e.Err)
}

func (e *RetryLimitError) Unwrap() error { return e.Err }
