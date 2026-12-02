// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"errors"

	"github.com/gsoultan/caduceus/clickhouse"
)

// Result is a database/sql result.
type Result struct {
	result clickhouse.Result
}

var errLastInsertID = errors.New("clickhouse: LastInsertId is not supported: ClickHouse has no generated keys")

// LastInsertId is not supported.
func (r Result) LastInsertId() (int64, error) { return 0, errLastInsertID }

// RowsAffected is the rows the statement inserted.
func (r Result) RowsAffected() (int64, error) { return r.result.RowsAffected(), nil }
