// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"time"

	"github.com/gsoultan/caduceus/mssql"
)

// Tx is a database/sql transaction.
type Tx struct {
	tx  *mssql.Tx
	ctx context.Context
}

// Commit commits the transaction under the context BeginTx was given, which
// database/sql says holds until the transaction ends: its deadline bounds
// the COMMIT too. It used to be waited for without one.
func (t *Tx) Commit() error { return t.tx.Commit(t.ctx) }

// Rollback rolls the transaction back within teardownTimeout: database/sql
// calls it once the context is done, so it cannot have that one, and a
// server that stopped answering must not hold it up for ever.
func (t *Tx) Rollback() error {
	ctx, cancel := context.WithTimeout(context.Background(), teardownTimeout)
	defer cancel()
	return t.tx.Rollback(ctx)
}

// teardownTimeout bounds a rollback.
const teardownTimeout = 10 * time.Second
