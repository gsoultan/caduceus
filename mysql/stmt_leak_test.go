// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"strconv"
	"testing"
)

// With the statement cache off, a statement prepared for one Exec was closed
// only when its rows were read to the end: an error halfway through them
// left it open on the server, where every one counts against the server's
// max_prepared_stmt_count, shared by every session.
func TestLiveExecClosesItsStatementOnAnError(t *testing.T) {
	c := connectWith(t, withParam(liveURL(t), "statementCacheCapacity=-1"))
	ctx := t.Context()
	open := func() int {
		var name, value string
		if err := c.QueryRow(ctx, "SHOW GLOBAL STATUS LIKE 'Prepared_stmt_count'").Scan(&name, &value); err != nil {
			t.Fatal(err)
		}
		n, _ := strconv.Atoi(value)
		return n
	}
	before := open()
	// The third row's subquery returns two rows, an error after two good ones.
	const failing = "SELECT IF(n = ?, (SELECT 1 UNION SELECT 2), n) FROM (SELECT 1 n UNION ALL SELECT 2 UNION ALL SELECT 3) t"
	for range 20 {
		if _, err := c.Exec(ctx, failing, 3); err == nil {
			t.Fatal("the failing statement succeeded")
		}
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if leaked := open() - before; leaked >= 20 {
		t.Fatalf("%d statements were left open on the server", leaked)
	}
}
