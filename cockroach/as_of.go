// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cockroach

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"time"

	"github.com/gsoultan/caduceus"
)

// AsOf is a point in the past to read at, with AS OF SYSTEM TIME. Reads at a
// past time take no locks, wait for no writes, and can be served by the
// nearest replica instead of the leaseholder.
type AsOf struct{ expr string }

// FollowerRead is the most recent time any replica can serve reads at,
// follower_read_timestamp(): the read goes to the nearest replica.
func FollowerRead() AsOf { return AsOf{"follower_read_timestamp()"} }

// At is the time t, which must be within the garbage collection window.
func At(t time.Time) AsOf {
	return AsOf{"'" + strconv.FormatInt(t.UnixNano(), 10) + ".0000000000'"}
}

// Ago is d before the statement runs, such as 10*time.Second.
func Ago(d time.Duration) AsOf {
	return AsOf{"'-" + strconv.FormatInt(d.Abs().Microseconds(), 10) + "us'"}
}

// MaxStaleness is a bounded staleness read: the freshest time, no older than
// d, that the nearest replica can serve without waiting. Only a statement
// reading one row by its key, outside an explicit transaction, takes it.
func MaxStaleness(d time.Duration) AsOf {
	return AsOf{"with_max_staleness('" + strconv.FormatInt(d.Abs().Microseconds(), 10) + "us')"}
}

// Clause is the AS OF SYSTEM TIME clause, to put after a SELECT's FROM.
func (a AsOf) Clause() string {
	if a.expr == "" {
		return ""
	}
	return "AS OF SYSTEM TIME " + a.expr
}

func (a AsOf) String() string { return a.Clause() }

// errNoTime is an AsOf with no time, the zero value.
var errNoTime = errors.New("cockroach: an AsOf with no time")

// ReadAsOf runs fn in a read-only transaction that reads at the time at.
// Such a transaction cannot fail with a retryable error, so fn runs once.
func ReadAsOf(ctx context.Context, db Beginner, at AsOf, fn func(*caduceus.Tx) error) (err error) {
	if at.expr == "" {
		return errNoTime
	}
	tx, err := db.BeginTx(ctx, caduceus.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() {
		if rollback := tx.Rollback(ctx); err != nil && rollback != nil && !errors.Is(rollback, caduceus.ErrTxClosed) {
			err = errors.Join(err, rollback)
		}
	}()
	if _, err := tx.Exec(ctx, "SET TRANSACTION "+at.Clause()); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ReadSQLAsOf is ReadAsOf for database/sql.
func ReadSQLAsOf(ctx context.Context, db *sql.DB, at AsOf, fn func(*sql.Tx) error) (err error) {
	if at.expr == "" {
		return errNoTime
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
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
	if _, err := tx.ExecContext(ctx, "SET TRANSACTION "+at.Clause()); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}
