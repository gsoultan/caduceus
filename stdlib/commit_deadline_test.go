// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib_test

import (
	"context"
	"testing"
	"time"
)

// Commit ran under context.Background, whatever context BeginTx was given:
// a COMMIT the server was slow to answer, here held up by a deferred
// trigger, was waited for well past the transaction's deadline.
func TestLiveCommitKeepsTheBeginTxDeadline(t *testing.T) {
	db := liveDB(t)
	table := liveTable(t, db, "id int")
	setup := []string{
		"CREATE OR REPLACE FUNCTION " + table + "_slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(5); RETURN NULL; END $$",
		"CREATE CONSTRAINT TRIGGER slow AFTER INSERT ON " + table + " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION " + table + "_slow()",
	}
	for _, sql := range setup {
		if _, err := db.ExecContext(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _, _ = db.Exec("DROP FUNCTION IF EXISTS " + table + "_slow() CASCADE") })

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+table+" VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = tx.Commit()
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("Commit took %v, past its context's deadline (err %v)", took.Round(time.Millisecond), err)
	}
	if err == nil {
		t.Fatal("Commit succeeded past its deadline")
	}
}
