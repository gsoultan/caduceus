// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import "github.com/gsoultan/caduceus/mysql"

// Result is what a statement reported.
type Result struct {
	result mysql.Result
}

// LastInsertId is the AUTO_INCREMENT id the statement generated.
func (r Result) LastInsertId() (int64, error) { return int64(r.result.LastInsertID), nil }

// RowsAffected is the number of rows the statement changed.
func (r Result) RowsAffected() (int64, error) { return int64(r.result.RowsAffected), nil }
