// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

// Row is the result of QueryRow.
type Row struct {
	rows Rows
	err  error
}

// Scan reads the first row into dest and closes the result. It returns
// ErrNoRows when there is none.
func (r *Row) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	rows := &r.rows
	if !rows.Next() {
		if err := rows.Close(); err != nil {
			return err
		}
		return ErrNoRows
	}
	err := rows.Scan(dest...)
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	return err
}
