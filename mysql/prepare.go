// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import "context"

// StatementDescription is what the server says of a prepared statement.
type StatementDescription struct {
	SQL     string
	Params  int
	Columns []Column
}

// Prepare prepares sql on the server, if the connection does not have it
// already, and describes it. There is nothing to run it with but Exec and
// Query: they use the statement prepared here, by its SQL.
//
// With StatementCacheCapacity negative, nothing is kept, and the statement is
// closed again once described.
func (c *Conn) Prepare(ctx context.Context, sql string) (StatementDescription, error) {
	if err := c.enter(ctx); err != nil {
		return StatementDescription{}, err
	}
	defer c.leave()
	s, err := c.statement(sql)
	if err != nil {
		return StatementDescription{}, err
	}
	if c.cache == nil {
		c.queueClose(s.id)
	}
	return StatementDescription{SQL: sql, Params: s.params, Columns: s.columns}, nil
}
