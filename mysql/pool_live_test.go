// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func pool(t testing.TB, tweak func(*PoolConfig)) *Pool {
	t.Helper()
	config, err := ParsePoolConfig(liveURL(t))
	if err != nil {
		t.Fatal(err)
	}
	config.HealthCheckPeriod = -1
	if tweak != nil {
		tweak(config)
	}
	p, err := NewPoolConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

type liveUser struct {
	ID        int64
	UserName  string
	CreatedAt time.Time `db:"created"`
}

// TestLivePoolCollect proves CollectRows, CollectOneRow, CollectExactlyOneRow
// and the RowTo functions over a Pool, in the text and binary protocols, and
// that the connection each query took is back in the pool once its rows are
// collected.
func TestLivePoolCollect(t *testing.T) {
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1 })
	ctx := t.Context()
	const users = "SELECT 1 AS id, 'ada' AS user_name, CAST('2026-01-02' AS DATETIME) AS created UNION ALL SELECT ?, 'grace', CAST('2026-03-04' AS DATETIME) ORDER BY id"

	rows, err := p.Query(ctx, users, 2)
	if err != nil {
		t.Fatal(err)
	}
	got, err := CollectRows(rows, RowToStructByName[liveUser])
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[1].UserName != "grace" || got[1].CreatedAt.Month() != 3 {
		t.Fatalf("got %+v", got)
	}

	// With MaxConns 1, each of these waits until the timeout if the last
	// kept the connection.
	short, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err = p.Query(short, "SELECT 1 AS id, 'ada' AS user_name, NOW() AS created")
	if err != nil {
		t.Fatal(err)
	}
	first, err := CollectOneRow(rows, RowToAddrOfStructByPos[liveUser])
	if err != nil || first.ID != 1 {
		t.Fatalf("CollectOneRow = %+v, %v", first, err)
	}
	rows, _ = p.Query(short, users, 2)
	if _, err := CollectExactlyOneRow(rows, RowToMap); !errors.Is(err, ErrTooManyRows) {
		t.Fatalf("CollectExactlyOneRow err = %v, want ErrTooManyRows", err)
	}
	rows, _ = p.Query(short, "SELECT 1 FROM DUAL WHERE 1 = 0")
	if _, err := CollectOneRow(rows, RowTo[int]); !errors.Is(err, ErrNoRows) {
		t.Fatalf("CollectOneRow of nothing err = %v, want ErrNoRows", err)
	}
	rows, _ = p.Query(short, "SELECT 'x' AS a, ? AS b", 2)
	m, err := CollectExactlyOneRow(rows, RowToMap)
	if err != nil || len(m) != 2 || m["a"] == nil || m["b"] == nil {
		t.Fatalf("RowToMap = %#v, %v", m, err)
	}
	rows, _ = p.Query(short, "SELECT 1 AS nope")
	if _, err := CollectRows(rows, RowToStructByName[liveUser]); err == nil {
		t.Fatal("a column without a field mapped to a struct")
	}

	var n int
	if err := p.QueryRow(short, "SELECT 41 + ?", 1).Scan(&n); err != nil || n != 42 {
		t.Fatalf("QueryRow = %d, %v", n, err)
	}
	if err := p.QueryRow(short, "SELECT 1 FROM DUAL WHERE 1 = 0").Scan(&n); !errors.Is(err, ErrNoRows) {
		t.Fatalf("QueryRow of nothing err = %v", err)
	}
	if _, err := p.Query(short, "SELECT * FROM no_such_table_here"); err == nil {
		t.Fatal("a failed query succeeded")
	}
	if _, err := p.Query(short, "DO 1"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(short, "DO 1"); err != nil {
		t.Fatal(err)
	}
	if s := p.Stat(); s.TotalConns() != 1 || s.AcquiredConns() != 0 {
		t.Fatalf("total %d, acquired %d, want 1 and 0", s.TotalConns(), s.AcquiredConns())
	}
}

// TestLivePoolEndsAnAbandonedTransaction proves a connection given back with
// a transaction open is handed to the next caller with none, the
// transaction's work undone, and that one given back without costs no reset:
// a session variable survives.
func TestLivePoolEndsAnAbandonedTransaction(t *testing.T) {
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1 })
	ctx := t.Context()
	if _, err := p.Exec(ctx, "CREATE TABLE IF NOT EXISTS pool_abandoned (id INT) ENGINE=InnoDB"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = p.Exec(context.Background(), "DROP TABLE pool_abandoned") })

	c, err := p.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, "SET @kept = 7"); err != nil {
		t.Fatal(err)
	}
	c.Release()
	var kept *int
	if err := p.QueryRow(ctx, "SELECT @kept").Scan(&kept); err != nil || kept == nil || *kept != 7 {
		t.Fatalf("@kept = %v, %v; a connection with no transaction was reset", kept, err)
	}

	c, err = p.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Begin(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, "INSERT INTO pool_abandoned VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	c.Release()
	c.Release()

	// Had the transaction been left open, its own session would see its row.
	var count int
	if err := p.QueryRow(ctx, "SELECT COUNT(*) FROM pool_abandoned").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("%d rows: the abandoned transaction was not rolled back", count)
	}
	tx, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback(ctx)
}

// TestLivePoolTransactions proves BeginFunc commits on nil and rolls back on
// an error and a panic, and gives the connection back each time.
func TestLivePoolTransactions(t *testing.T) {
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1 })
	ctx := t.Context()
	if _, err := p.Exec(ctx, "DROP TABLE IF EXISTS pool_tx"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, "CREATE TABLE pool_tx (id INT) ENGINE=InnoDB"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = p.Exec(context.Background(), "DROP TABLE pool_tx") })

	if err := p.BeginFunc(ctx, func(tx *Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO pool_tx VALUES (?)", 1)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("no")
	if err := p.BeginFunc(ctx, func(tx *Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO pool_tx VALUES (?)", 2); err != nil {
			return err
		}
		return failed
	}); !errors.Is(err, failed) {
		t.Fatalf("err = %v", err)
	}
	func() {
		defer func() { _ = recover() }()
		_ = p.BeginTxFunc(ctx, TxOptions{Isolation: "SERIALIZABLE"}, func(tx *Tx) error {
			_, _ = tx.Exec(ctx, "INSERT INTO pool_tx VALUES (?)", 3)
			panic("boom")
		})
	}()
	rows, err := p.Query(ctx, "SELECT id FROM pool_tx ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	ids, err := CollectRows(rows, RowTo[int])
	if err != nil || len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("ids = %v, %v; want [1]", ids, err)
	}
}

// TestLivePoolConcurrent runs many callers through a small pool; run with
// -race.
func TestLivePoolConcurrent(t *testing.T) {
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 3 })
	ctx := t.Context()
	var wg sync.WaitGroup
	for g := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 20 {
				var n int
				if err := p.QueryRow(ctx, "SELECT ? + ?", g, i).Scan(&n); err != nil || n != g+i {
					t.Errorf("got %d, %v; want %d", n, err, g+i)
					return
				}
			}
		}()
	}
	wg.Wait()
	if s := p.Stat(); s.NewConnsCount() > 3 {
		t.Fatalf("%d connections opened, want at most 3", s.NewConnsCount())
	}
}

// TestLivePoolClosed proves a closed pool refuses work.
func TestLivePoolClosed(t *testing.T) {
	p := pool(t, nil)
	if err := p.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	p.Close()
	if _, err := p.Exec(t.Context(), "DO 1"); !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("err = %v, want ErrPoolClosed", err)
	}
}

type recordingTracer struct {
	mu    sync.Mutex
	start []TraceQueryStartData
	end   []TraceQueryEndData
}

type traceKey struct{}

func (r *recordingTracer) TraceQueryStart(ctx context.Context, _ *Conn, data TraceQueryStartData) context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.start = append(r.start, data)
	return context.WithValue(ctx, traceKey{}, len(r.start))
}

func (r *recordingTracer) TraceQueryEnd(ctx context.Context, _ *Conn, data TraceQueryEndData) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ctx.Value(traceKey{}) != len(r.start) {
		panic("TraceQueryEnd did not get the context TraceQueryStart returned")
	}
	r.end = append(r.end, data)
}

// TestLiveTracer proves the tracer sees each statement start and end, a
// query's end only once its rows are done, with the rows Exec changed and
// the error a statement failed with; and not the COMMIT a Tx sends, nor the
// statements the driver runs itself.
func TestLiveTracer(t *testing.T) {
	tracer := &recordingTracer{}
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1; c.ConnConfig.Tracer = tracer })
	ctx := t.Context()
	if _, err := p.Exec(ctx, "CREATE TEMPORARY TABLE traced (id INT)"); err != nil {
		t.Fatal(err)
	}
	tracer.start, tracer.end = nil, nil

	rows, err := p.Query(ctx, "SELECT ? UNION ALL SELECT 2", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(tracer.start) != 1 || len(tracer.end) != 0 {
		t.Fatalf("while the rows are open: %d starts, %d ends", len(tracer.start), len(tracer.end))
	}
	if tracer.start[0].SQL != "SELECT ? UNION ALL SELECT 2" || len(tracer.start[0].Args) != 1 {
		t.Fatalf("start = %+v", tracer.start[0])
	}
	if _, err := CollectRows(rows, RowTo[int]); err != nil {
		t.Fatal(err)
	}
	if len(tracer.end) != 1 || tracer.end[0].Err != nil {
		t.Fatalf("after the rows: ends %+v", tracer.end)
	}

	if err := p.BeginFunc(ctx, func(tx *Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO traced VALUES (1), (2)")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(tracer.end) != 2 || tracer.end[1].RowsAffected != 2 {
		t.Fatalf("after Exec: ends %+v; want the COMMIT untraced and 2 rows affected", tracer.end)
	}

	if err := p.QueryRow(ctx, "SELECT * FROM no_such_table_here").Scan(new(int)); err == nil {
		t.Fatal("a failed query succeeded")
	}
	var serverErr *Error
	if len(tracer.end) != 3 || !errors.As(tracer.end[2].Err, &serverErr) {
		t.Fatalf("after a failed query: ends %+v", tracer.end)
	}
}
