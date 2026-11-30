// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"errors"

	"github.com/gsoultan/caduceus/mssql"
)

// Result is a database/sql result.
type Result struct {
	result mssql.Result
}

var errLastInsertID = errors.New("mssql: LastInsertId is not supported: SQL Server has none to report; use an OUTPUT clause or SELECT SCOPE_IDENTITY()")

// LastInsertId is not supported.
func (r Result) LastInsertId() (int64, error) { return 0, errLastInsertID }

// RowsAffected is the rows the statement changed.
func (r Result) RowsAffected() (int64, error) { return r.result.RowsAffected, nil }
