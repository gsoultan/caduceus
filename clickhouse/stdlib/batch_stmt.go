// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"database/sql/driver"
	"errors"

	"github.com/gsoultan/caduceus/clickhouse"
)

// BatchStmt is an INSERT prepared in a transaction: each Exec adds a row to
// its batch, which the transaction's Commit sends.
type BatchStmt struct {
	batch *clickhouse.Batch
	row   []any
}

var _ driver.StmtExecContext = (*BatchStmt)(nil)

var errQueryBatch = errors.New("clickhouse: an INSERT prepared in a transaction takes rows with Exec, not Query")

// Close does nothing: the batch goes with the transaction.
func (s *BatchStmt) Close() error { return nil }

// NumInput is the batch's column count.
func (s *BatchStmt) NumInput() int { return len(s.batch.Columns()) }

// Exec adds a row.
func (s *BatchStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.row = s.row[:0]
	for _, a := range args {
		s.row = append(s.row, a)
	}
	return s.append()
}

// ExecContext adds a row.
func (s *BatchStmt) ExecContext(_ context.Context, args []driver.NamedValue) (driver.Result, error) {
	s.row = s.row[:0]
	for _, a := range args {
		s.row = append(s.row, a.Value)
	}
	return s.append()
}

func (s *BatchStmt) append() (driver.Result, error) {
	if err := s.batch.Append(s.row...); err != nil {
		return nil, err
	}
	return driver.RowsAffected(1), nil
}

// Query is refused.
func (s *BatchStmt) Query([]driver.Value) (driver.Rows, error) { return nil, errQueryBatch }
