// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

func pool(t testing.TB, tweak func(*PoolConfig)) *Pool {
	t.Helper()
	url := os.Getenv("MSSQL_URL")
	if url == "" {
		t.Skip("MSSQL_URL not set")
	}
	config, err := ParsePoolConfig(url)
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
// and the RowTo functions over a Pool, and that the connection each query took
// is back in the pool once its rows are collected.
func TestLivePoolCollect(t *testing.T) {
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1 })
	ctx := t.Context()
	const users = "SELECT id, user_name, created FROM (VALUES (1, N'ada', CAST('2026-01-02' AS datetime2)), (2, N'grace', CAST('2026-03-04' AS datetime2))) AS u(id, user_name, created) ORDER BY id"

	rows, err := p.Query(ctx, users)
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

	// With MaxConns 1, each of these waits forever if the last kept the
	// connection.
	short, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err = p.Query(short, users)
	if err != nil {
		t.Fatal(err)
	}
	first, err := CollectOneRow(rows, RowToAddrOfStructByPos[liveUser])
	if err != nil || first.ID != 1 {
		t.Fatalf("CollectOneRow = %+v, %v", first, err)
	}
	rows, _ = p.Query(short, users)
	if _, err := CollectExactlyOneRow(rows, RowToMap); !errors.Is(err, ErrTooManyRows) {
		t.Fatalf("CollectExactlyOneRow err = %v, want ErrTooManyRows", err)
	}
	rows, _ = p.Query(short, "SELECT 1 WHERE 1 = 0")
	if _, err := CollectOneRow(rows, RowTo[int]); !errors.Is(err, ErrNoRows) {
		t.Fatalf("CollectOneRow of nothing err = %v, want ErrNoRows", err)
	}
	rows, _ = p.Query(short, "SELECT N'x' AS a, 2 AS b")
	m, err := CollectExactlyOneRow(rows, RowToMap)
	if err != nil || m["a"] != "x" || m["b"] != int64(2) {
		t.Fatalf("RowToMap = %#v, %v", m, err)
	}
	rows, _ = p.Query(short, "SELECT 1, 2")
	if _, err := CollectRows(rows, RowToStructByName[liveUser]); err == nil {
		t.Fatal("unnamed columns mapped to a struct")
	}

	var n int
	if err := p.QueryRow(short, "SELECT 41 + 1").Scan(&n); err != nil || n != 42 {
		t.Fatalf("QueryRow = %d, %v", n, err)
	}
	if err := p.QueryRow(short, "SELECT 1 WHERE 1 = 0").Scan(&n); !errors.Is(err, ErrNoRows) {
		t.Fatalf("QueryRow of nothing err = %v", err)
	}
	if _, err := p.Query(short, "SELECT * FROM no_such_table_here"); err == nil {
		t.Fatal("a failed query succeeded")
	}
	if _, err := p.Exec(short, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if s := p.Stat(); s.TotalConns() != 1 || s.AcquiredConns() != 0 {
		t.Fatalf("total %d, acquired %d, want 1 and 0", s.TotalConns(), s.AcquiredConns())
	}
}

// TestLivePoolResetsTheSession proves a connection given back with a
// transaction open and a temporary table is handed to the next caller with
// neither: the session is reset on the server.
func TestLivePoolResetsTheSession(t *testing.T) {
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1 })
	ctx := t.Context()
	c, err := p.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c.Conn, "CREATE TABLE #left_behind (id int)")
	if _, err := c.Begin(ctx); err != nil {
		t.Fatal(err)
	}
	exec(t, c.Conn, "INSERT INTO #left_behind VALUES (1)")
	c.Release()
	c.Release()

	var trancount int
	var table *int
	if err := p.QueryRow(ctx, "SELECT @@TRANCOUNT, OBJECT_ID('tempdb..#left_behind')").Scan(&trancount, &table); err != nil {
		t.Fatal(err)
	}
	if trancount != 0 || table != nil {
		t.Fatalf("@@TRANCOUNT %d, temporary table %v: the session was not reset", trancount, table)
	}
}

// TestLivePoolTransactions proves BeginFunc commits on nil and rolls back on
// an error and a panic, and gives the connection back each time.
func TestLivePoolTransactions(t *testing.T) {
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1 })
	ctx := t.Context()
	if _, err := p.Exec(ctx, "IF OBJECT_ID('pool_tx') IS NOT NULL DROP TABLE pool_tx; CREATE TABLE pool_tx (id int)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = p.Exec(context.Background(), "DROP TABLE pool_tx") })

	if err := p.BeginFunc(ctx, func(tx *Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO pool_tx VALUES (@p1)", 1)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("no")
	if err := p.BeginFunc(ctx, func(tx *Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO pool_tx VALUES (@p1)", 2); err != nil {
			return err
		}
		return failed
	}); !errors.Is(err, failed) {
		t.Fatalf("err = %v", err)
	}
	func() {
		defer func() { _ = recover() }()
		_ = p.BeginTxFunc(ctx, TxOptions{Isolation: "SERIALIZABLE"}, func(tx *Tx) error {
			_, _ = tx.Exec(ctx, "INSERT INTO pool_tx VALUES (@p1)", 3)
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
	var level int
	if err := p.QueryRow(ctx, "SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID").Scan(&level); err != nil || level != 2 {
		t.Fatalf("isolation level %d after a serializable transaction, want 2 (read committed); err %v", level, err)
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
				if err := p.QueryRow(ctx, "SELECT @p1 + @p2", g, i).Scan(&n); err != nil || n != g+i {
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
	if _, err := p.Exec(t.Context(), "SELECT 1"); !errors.Is(err, ErrPoolClosed) {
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
// the error a statement failed with; and not the COMMIT a Tx sends.
func TestLiveTracer(t *testing.T) {
	tracer := &recordingTracer{}
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1; c.ConnConfig.Tracer = tracer })
	ctx := t.Context()

	rows, err := p.Query(ctx, "SELECT @p1 UNION ALL SELECT 2", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(tracer.start) != 1 || len(tracer.end) != 0 {
		t.Fatalf("while the rows are open: %d starts, %d ends", len(tracer.start), len(tracer.end))
	}
	if tracer.start[0].SQL != "SELECT @p1 UNION ALL SELECT 2" || len(tracer.start[0].Args) != 1 {
		t.Fatalf("start = %+v", tracer.start[0])
	}
	if _, err := CollectRows(rows, RowTo[int]); err != nil {
		t.Fatal(err)
	}
	if len(tracer.end) != 1 || tracer.end[0].Err != nil {
		t.Fatalf("after the rows: ends %+v", tracer.end)
	}

	if err := p.BeginFunc(ctx, func(tx *Tx) error {
		_, err := tx.Exec(ctx, "SELECT 1 AS x INTO #traced UNION ALL SELECT 2")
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
