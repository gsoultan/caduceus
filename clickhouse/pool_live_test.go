// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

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
	url := os.Getenv("CLICKHOUSE_URL")
	if url == "" {
		t.Skip("CLICKHOUSE_URL not set")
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
	ID        uint64
	UserName  string
	CreatedAt time.Time `db:"created"`
}

// TestLivePoolCollect proves CollectRows, CollectOneRow, CollectExactlyOneRow
// and the RowTo functions over a Pool, and that the connection each query took
// is back in the pool once its rows are collected.
func TestLivePoolCollect(t *testing.T) {
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1 })
	ctx := t.Context()
	const users = "SELECT number + 1 AS id, ['ada', 'grace'][number + 1] AS user_name, toDateTime('2026-01-02 00:00:00', 'UTC') + number * 86400 AS created FROM system.numbers LIMIT ?"

	rows, err := p.Query(ctx, users, 2)
	if err != nil {
		t.Fatal(err)
	}
	got, err := CollectRows(rows, RowToStructByName[liveUser])
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[1].UserName != "grace" || got[1].CreatedAt.Day() != 3 {
		t.Fatalf("got %+v", got)
	}

	// With MaxConns 1, each of these waits until the timeout if the last
	// kept the connection.
	short, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err = p.Query(short, users, 5)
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
	rows, _ = p.Query(short, "SELECT 1 WHERE 0")
	if _, err := CollectOneRow(rows, RowTo[uint8]); !errors.Is(err, ErrNoRows) {
		t.Fatalf("CollectOneRow of nothing err = %v, want ErrNoRows", err)
	}
	rows, _ = p.Query(short, "SELECT 'x' AS a, toInt32(2) AS b")
	m, err := CollectExactlyOneRow(rows, RowToMap)
	if err != nil || m["a"] != "x" || m["b"] != int32(2) {
		t.Fatalf("RowToMap = %#v, %v", m, err)
	}
	rows, _ = p.Query(short, "SELECT 1 AS nope")
	if _, err := CollectRows(rows, RowToStructByName[liveUser]); err == nil {
		t.Fatal("a column without a field mapped to a struct")
	}

	var n int64
	if err := p.QueryRow(short, "SELECT 41 + ?", 1).Scan(&n); err != nil || n != 42 {
		t.Fatalf("QueryRow = %d, %v", n, err)
	}
	if err := p.QueryRow(short, "SELECT 1 WHERE 0").Scan(&n); !errors.Is(err, ErrNoRows) {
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

// TestLivePoolBatch proves a batch from a Pool gives its connection back
// when sent, and when aborted, which closes it.
func TestLivePoolBatch(t *testing.T) {
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1 })
	ctx := t.Context()
	if _, err := p.Exec(ctx, "CREATE TABLE IF NOT EXISTS pool_batch (id UInt64, name String) ENGINE = Memory"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = p.Exec(context.Background(), "DROP TABLE pool_batch") })
	if _, err := p.Exec(ctx, "TRUNCATE TABLE pool_batch"); err != nil {
		t.Fatal(err)
	}

	short, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	b, err := p.PrepareBatch(short, "INSERT INTO pool_batch")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := b.Append(uint64(i), "n"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Send(); err != nil {
		t.Fatal(err)
	}
	b, err = p.PrepareBatch(short, "INSERT INTO pool_batch")
	if err != nil {
		t.Fatal(err)
	}
	_ = b.Append(uint64(9), "gone")
	_ = b.Abort()
	_ = b.Abort()

	var count uint64
	if err := p.QueryRow(short, "SELECT count() FROM pool_batch").Scan(&count); err != nil || count != 3 {
		t.Fatalf("count = %d, %v; want 3", count, err)
	}
	if s := p.Stat(); s.AcquiredConns() != 0 || s.NewConnsCount() != 2 {
		t.Fatalf("acquired %d, opened %d; want 0 and 2 (the abort closes one)", s.AcquiredConns(), s.NewConnsCount())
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
				var n int64
				if err := p.QueryRow(ctx, "SELECT toInt64(?) + toInt64(?)", g, i).Scan(&n); err != nil || n != int64(g+i) {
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
// query's end only once its rows are done, with the rows Exec wrote and the
// error a statement failed with.
func TestLiveTracer(t *testing.T) {
	tracer := &recordingTracer{}
	p := pool(t, func(c *PoolConfig) { c.MaxConns = 1; c.ConnConfig.Tracer = tracer })
	ctx := t.Context()
	if _, err := p.Exec(ctx, "CREATE TABLE IF NOT EXISTS traced (id UInt8) ENGINE = Memory"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = p.Exec(context.Background(), "DROP TABLE traced") })
	tracer.start, tracer.end = nil, nil

	rows, err := p.Query(ctx, "SELECT number FROM system.numbers LIMIT ?", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(tracer.start) != 1 || len(tracer.end) != 0 {
		t.Fatalf("while the rows are open: %d starts, %d ends", len(tracer.start), len(tracer.end))
	}
	if tracer.start[0].SQL != "SELECT number FROM system.numbers LIMIT ?" || len(tracer.start[0].Args) != 1 {
		t.Fatalf("start = %+v", tracer.start[0])
	}
	if _, err := CollectRows(rows, RowTo[uint64]); err != nil {
		t.Fatal(err)
	}
	if len(tracer.end) != 1 || tracer.end[0].Err != nil {
		t.Fatalf("after the rows: ends %+v", tracer.end)
	}

	if _, err := p.Exec(ctx, "INSERT INTO traced SELECT number FROM system.numbers LIMIT 2"); err != nil {
		t.Fatal(err)
	}
	if len(tracer.end) != 2 || tracer.end[1].RowsAffected != 2 {
		t.Fatalf("after Exec: ends %+v; want 2 rows written", tracer.end)
	}

	if err := p.QueryRow(ctx, "SELECT * FROM no_such_table_here").Scan(new(int)); err == nil {
		t.Fatal("a failed query succeeded")
	}
	var serverErr *Exception
	if len(tracer.end) != 3 || !errors.As(tracer.end[2].Err, &serverErr) {
		t.Fatalf("after a failed query: ends %+v", tracer.end)
	}
}
