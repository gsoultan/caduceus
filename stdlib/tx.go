// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"database/sql/driver"

	"github.com/gsoultan/caduceus"
)

// tx is a transaction. Its statements run on the connection, which sends the
// deferred BEGIN in front of the first.
type tx struct {
	tx  *caduceus.Tx
	ctx context.Context
}

var _ driver.Tx = tx{}

// Commit commits the transaction under the context BeginTx was given, which
// database/sql says holds until the transaction ends: its deadline bounds
// the COMMIT too. It used to be waited for without one, however long a
// server that had stopped answering took.
func (t tx) Commit() error { return t.tx.Commit(t.ctx) }

// Rollback rolls the transaction back, within teardownTimeout: it is
// teardown, which a dead server must not hold up.
func (t tx) Rollback() error {
	ctx, cancel := context.WithTimeout(context.Background(), teardownTimeout)
	defer cancel()
	return t.tx.Rollback(ctx)
}
