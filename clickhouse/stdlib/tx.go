// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"errors"

	"github.com/gsoultan/caduceus/clickhouse"
)

// Tx is a database/sql transaction: the batches of the INSERTs prepared in
// it.
type Tx struct {
	conn    *Conn
	batches []*clickhouse.Batch
}

// Commit sends every batch. The first error stops it, and abandons the
// batches after it.
func (t *Tx) Commit() error {
	if t.conn.tx != t {
		return nil
	}
	t.conn.tx = nil
	var errs []error
	for _, b := range t.batches {
		if len(errs) > 0 {
			_ = b.Abort()
			continue
		}
		if _, err := b.Send(); err != nil && !errors.Is(err, clickhouse.ErrBatchDone) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Rollback abandons every batch, which closes the connection: the protocol
// cannot take back an INSERT once begun. It is idempotent.
func (t *Tx) Rollback() error {
	if t.conn.tx != t {
		return nil
	}
	t.conn.tx = nil
	for _, b := range t.batches {
		_ = b.Abort()
	}
	return nil
}
