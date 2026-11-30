// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"

	"github.com/gsoultan/caduceus/mysql"
)

// Tx is a database/sql transaction.
type Tx struct {
	tx *mysql.Tx
}

// Commit commits the transaction.
func (t *Tx) Commit() error { return t.tx.Commit(context.Background()) }

// Rollback rolls the transaction back.
func (t *Tx) Rollback() error { return t.tx.Rollback(context.Background()) }
