// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cockroach

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/gsoultan/caduceus"
)

// DefaultMaxRetries is how many times a Retrier with no MaxRetries runs a
// transaction's function again after a retryable error.
const DefaultMaxRetries = 50

// Beginner begins a transaction with options: a *caduceus.Conn or a
// *caduceus.Pool.
type Beginner interface {
	BeginTx(ctx context.Context, options caduceus.TxOptions) (*caduceus.Tx, error)
}

var (
	_ Beginner = (*caduceus.Conn)(nil)
	_ Beginner = (*caduceus.Pool)(nil)
)

// Retrier runs transactions the way CockroachDB asks clients to: inside the
// savepoint cockroach_restart, rolling back to it and running the function
// again when the transaction fails with a retryable error (SQLSTATE 40001),
// and committing with RELEASE SAVEPOINT. Running again inside the same
// transaction keeps the priority it gained, so a transaction that keeps
// losing to others wins in the end. After the first retry it waits a
// little before each, longer each time up to a tenth of a second, so that
// transactions that keep meeting spread out.
//
// The zero Retrier retries up to DefaultMaxRetries times.
type Retrier struct {
	// MaxRetries bounds the retries; 0 means DefaultMaxRetries and a
	// negative number no bound.
	MaxRetries int
}

// ExecuteTx runs fn in a transaction on db with retries, as the zero Retrier
// does.
func ExecuteTx(ctx context.Context, db Beginner, options caduceus.TxOptions, fn func(*caduceus.Tx) error) error {
	return Retrier{}.ExecuteTx(ctx, db, options, fn)
}

// ExecuteSQLTx runs fn in a database/sql transaction with retries, as the
// zero Retrier does.
func ExecuteSQLTx(ctx context.Context, db *sql.DB, options *sql.TxOptions, fn func(*sql.Tx) error) error {
	return Retrier{}.ExecuteSQLTx(ctx, db, options, fn)
}

// ExecuteTx begins a transaction on db and runs fn in it, again each time it
// fails with a retryable error, then commits. fn must be safe to run more
// than once: everything it did in the database is undone before it runs
// again, but nothing it did elsewhere is.
//
// fn's own error, one that is not retryable, rolls the transaction back and
// is returned as it is. After MaxRetries retries the last error is returned
// in a *RetryLimitError. A commit whose outcome CockroachDB cannot tell is
// returned as an *AmbiguousCommitError: the transaction may have committed.
func (r Retrier) ExecuteTx(ctx context.Context, db Beginner, options caduceus.TxOptions, fn func(*caduceus.Tx) error) (err error) {
	tx, err := db.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer func() {
		// After a commit this only says ErrTxClosed; it is what rolls the
		// transaction back on an error or a panic.
		if rollback := tx.Rollback(ctx); err != nil && rollback != nil && !errors.Is(rollback, caduceus.ErrTxClosed) {
			err = errors.Join(err, rollback)
		}
	}()
	exec := func(ctx context.Context, q string) error {
		_, err := tx.Exec(ctx, q)
		return err
	}
	if err := r.run(ctx, exec, func() error { return fn(tx) }); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ExecuteSQLTx is ExecuteTx for database/sql, on a *sql.DB of any driver
// that speaks to CockroachDB, this module's or another.
func (r Retrier) ExecuteSQLTx(ctx context.Context, db *sql.DB, options *sql.TxOptions, fn func(*sql.Tx) error) (err error) {
	tx, err := db.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			if rollback := tx.Rollback(); rollback != nil && !errors.Is(rollback, sql.ErrTxDone) {
				err = errors.Join(err, rollback)
			}
		}
	}()
	exec := func(ctx context.Context, q string) error {
		_, err := tx.ExecContext(ctx, q)
		return err
	}
	if err := r.run(ctx, exec, func() error { return fn(tx) }); err != nil {
		return err
	}
	return tx.Commit()
}

// restartSavepoint is the savepoint CockroachDB gives retries to.
const restartSavepoint = "cockroach_restart"

// run is the retry loop, on a transaction that exec runs statements in.
func (r Retrier) run(ctx context.Context, exec func(context.Context, string) error, fn func() error) error {
	if err := exec(ctx, "SAVEPOINT "+restartSavepoint); err != nil {
		return err
	}
	limit := r.MaxRetries
	if limit == 0 {
		limit = DefaultMaxRetries
	}
	for retries := 0; ; retries++ {
		err := fn()
		if err == nil {
			if err = ctx.Err(); err != nil {
				return err
			}
			// RELEASE is where CockroachDB commits; COMMIT after it only
			// ends what is already done.
			if err = exec(ctx, "RELEASE SAVEPOINT "+restartSavepoint); err == nil {
				return nil
			}
			if !IsRetryable(err) {
				return ambiguous(err)
			}
		}
		if !IsRetryable(err) {
			return err
		}
		if limit > 0 && retries >= limit {
			return &RetryLimitError{Retries: retries, Err: err}
		}
		if cerr := ctx.Err(); cerr != nil {
			return errors.Join(err, cerr)
		}
		if rerr := exec(ctx, "ROLLBACK TO SAVEPOINT "+restartSavepoint); rerr != nil {
			return errors.Join(err, rerr)
		}
		if werr := wait(ctx, retries); werr != nil {
			return errors.Join(err, werr)
		}
	}
}

// maxBackoff bounds the wait before a retry.
const maxBackoff = 100 * time.Millisecond

// wait waits before the retry after retries others, longer each time, with
// jitter: transactions that keep meeting each other spread out instead of
// meeting again.
func wait(ctx context.Context, retries int) error {
	if retries == 0 {
		return nil // the first retry runs at once
	}
	d := maxBackoff
	if retries < 8 {
		d = min(maxBackoff, time.Millisecond<<retries)
	}
	d = d/2 + rand.N(d)
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// sqlState is how this package reads an error's SQLSTATE: caduceus's errors,
// and those of other PostgreSQL drivers, have it.
type sqlState interface{ SQLState() string }

// code returns err's SQLSTATE, or "".
func code(err error) string {
	var s sqlState
	if errors.As(err, &s) {
		return s.SQLState()
	}
	return ""
}

// IsRetryable reports whether err is one CockroachDB asks the client to run
// the transaction again for: SQLSTATE 40001, serialization_failure.
func IsRetryable(err error) bool {
	return code(err) == "40001"
}

// ambiguous returns err as an *AmbiguousCommitError when the commit's
// outcome is unknown: CockroachDB says so (SQLSTATE 40003), or the error is
// not the server's, as when the connection is lost while it waits.
func ambiguous(err error) error {
	switch c := code(err); {
	case c == "40003", c == "" && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded):
		return &AmbiguousCommitError{Err: err}
	}
	return err
}

// AmbiguousCommitError is a commit whose outcome is unknown: the transaction
// may or may not have committed. Running it again could apply it twice
// unless it is idempotent.
type AmbiguousCommitError struct{ Err error }

func (e *AmbiguousCommitError) Error() string {
	return "cockroach: the transaction may or may not have committed: " + e.Err.Error()
}

func (e *AmbiguousCommitError) Unwrap() error { return e.Err }

// RetryLimitError is a transaction that was still failing with a retryable
// error after Retries retries.
type RetryLimitError struct {
	Retries int
	Err     error
}

func (e *RetryLimitError) Error() string {
	return fmt.Sprintf("cockroach: the transaction failed after %d retries: %v", e.Retries, e.Err)
}

func (e *RetryLimitError) Unwrap() error { return e.Err }
