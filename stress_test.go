// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/wire"
)

// The stress tests run many goroutines' transactions through a pool far
// smaller than they are, against a live server, while the server's side of
// the pool is disrupted: backends killed, statements cancelled by the
// caller's context, serialization failures, deadlocks and errors inside
// savepoints. They then check what must still hold.
//
//   - Money moved between accounts in transactions is neither made nor lost,
//     whichever of them failed, were cancelled or had their backend killed.
//   - No connection is kept: once the load stops, none is in use, and the
//     server has no session of the pool idle in a transaction.
//   - The pool never has more than MaxConns sessions on the server.
//   - Every error is one the disruption explains. Any other fails the test.
//   - Close during load ends every caller promptly, with ErrPoolClosed or the
//     error of its statement, and leaves no goroutine behind (TestMain checks).
//
// They are short by default, a few seconds, for every run of the tests with a
// server. STRESS_DURATION, a time.Duration, runs them longer, as the weekly
// workflow does; STRESS_WORKERS sets how many goroutines share the pool.

const (
	stressAccounts = 16
	stressStart    = 1000
	stressMaxConns = 8
	stressApp      = "caduceus_stress"
)

func stressDuration(t *testing.T) time.Duration {
	if s := os.Getenv("STRESS_DURATION"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			t.Fatalf("STRESS_DURATION: %v", err)
		}
		return d
	}
	if testing.Short() {
		return time.Second
	}
	return 3 * time.Second
}

func stressWorkers(t *testing.T) int {
	if s := os.Getenv("STRESS_WORKERS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			t.Fatalf("STRESS_WORKERS: %q", s)
		}
		return n
	}
	return 8 * stressMaxConns
}

// stressPool opens a pool of stressMaxConns on DATABASE_URL, its sessions
// named so the server's view of them can be read, and a table of accounts
// for it named after the test.
func stressPool(t *testing.T) (*Pool, string) {
	t.Helper()
	pool := livePool(t, "", func(c *PoolConfig) {
		c.MaxConns = stressMaxConns
		c.MinConns = 2
		c.HealthCheckPeriod = 100 * time.Millisecond
		c.ConnConfig.RuntimeParams["application_name"] = stressApp
	})
	table := "stress_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	ctx := t.Context()
	if _, err := pool.Exec(ctx, "CREATE TABLE "+table+" (id int PRIMARY KEY, balance bigint NOT NULL)"); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	t.Cleanup(func() {
		admin := stressAdmin(t)
		defer admin.Close(context.Background())
		_, _ = admin.Exec(context.Background(), "DROP TABLE IF EXISTS "+table)
	})
	if _, err := pool.Exec(ctx, "INSERT INTO "+table+" SELECT g, $1 FROM generate_series(1, $2) g", stressStart, stressAccounts); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	return pool, table
}

// stressAdmin is a connection of its own, outside the pool, for looking at
// and disrupting the pool's sessions.
func stressAdmin(t *testing.T) *Conn {
	t.Helper()
	conn, err := Connect(context.Background(), os.Getenv("DATABASE_URL"), Options{})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return conn
}

// stressTally counts what the workers did, and the errors they met, by kind.
type stressTally struct {
	committed, rolledBack, retried atomic.Int64
	mu                             sync.Mutex
	errs                           map[string]int
	unexpected                     []error
}

func (s *stressTally) note(kind string) {
	s.mu.Lock()
	if s.errs == nil {
		s.errs = map[string]int{}
	}
	s.errs[kind]++
	s.mu.Unlock()
}

// expect files err under the disruption that explains it, or as unexpected.
func (s *stressTally) expect(ctx context.Context, err error) {
	if err == nil {
		return
	}
	var server *wire.Error
	switch {
	case errors.As(err, &server):
		switch server.Code {
		case "40001", "40P01": // serialization failure, deadlock
			s.note("retryable " + server.Code)
			return
		case "57P01", "57014": // terminated by the killer; statement cancelled
			s.note("server " + server.Code)
			return
		case "25P02": // statement after a failure the kill caused mid-transaction
			s.note("server " + server.Code)
			return
		}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		s.note("context")
		return
	case errors.Is(err, ErrPoolClosed):
		s.note("pool closed")
		return
	case errors.Is(err, wire.ErrClosed), wire.IsTimeout(err), isConnLost(err):
		s.note("connection lost")
		return
	case errors.Is(err, ErrTxCommitRollback):
		s.note("commit rolled back")
		return
	}
	if ctx.Err() != nil {
		// The load is over; a statement cut off by it may say so any way.
		s.note("stopping")
		return
	}
	s.mu.Lock()
	if len(s.unexpected) < 20 {
		s.unexpected = append(s.unexpected, err)
	}
	s.mu.Unlock()
}

// isConnLost reports an error that a killed backend leaves on its
// connection: the socket closed under a read or a write.
func isConnLost(err error) bool {
	var net interface{ Timeout() bool }
	return errors.As(err, &net) || errors.Is(err, wire.ErrClosed) || errors.Is(err, os.ErrDeadlineExceeded) ||
		containsAny(err.Error(), "EOF", "connection reset", "broken pipe", "use of closed", "terminating connection")
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
	}
	return false
}

// stressTransfer moves an amount between two accounts in one transaction of
// the kind op picks. Each leaves the total as it was, whether it commits, is
// rolled back, or dies with its connection.
func stressTransfer(ctx context.Context, pool *Pool, table string, op int, r *rand.Rand, tally *stressTally) {
	from, to := 1+r.IntN(stressAccounts), 1+r.IntN(stressAccounts)
	amount := 1 + r.IntN(10)
	move := "UPDATE " + table + " SET balance = balance + $2 WHERE id = $1"
	switch op {
	case 0, 1, 2: // read committed, rows locked in no fixed order: deadlocks
		tx, err := pool.Begin(ctx)
		if err != nil {
			tally.expect(ctx, err)
			return
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, move, from, -amount); err != nil {
			tally.expect(ctx, err)
			return
		}
		if _, err := tx.Exec(ctx, move, to, amount); err != nil {
			tally.expect(ctx, err)
			return
		}
		if err := tx.Commit(ctx); err != nil {
			tally.expect(ctx, err)
			return
		}
		tally.committed.Add(1)
	case 3, 4: // serializable read-then-write, retried on 40001
		for attempt := 0; attempt < 5 && ctx.Err() == nil; attempt++ {
			err := stressSerializable(ctx, pool, table, from, to, amount)
			var server *wire.Error
			if errors.As(err, &server) && server.Code == "40001" {
				tally.retried.Add(1)
				continue
			}
			if err != nil {
				tally.expect(ctx, err)
				return
			}
			tally.committed.Add(1)
			return
		}
	case 5: // a savepoint whose inside fails and is rolled back
		err := BeginFunc(ctx, pool, func(tx *Tx) error {
			if _, err := tx.Exec(ctx, move, from, -amount); err != nil {
				return err
			}
			sp, err := tx.Begin(ctx)
			if err != nil {
				return err
			}
			// Fails: the savepoint's work, and the error, are undone.
			if _, err := sp.Exec(ctx, "UPDATE "+table+" SET balance = balance / 0 WHERE id = $1", to); err == nil {
				return errors.New("division by zero succeeded")
			}
			if err := sp.Rollback(ctx); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, move, to, amount)
			return err
		})
		if err != nil {
			tally.expect(ctx, err)
			return
		}
		tally.committed.Add(1)
	case 6: // cancelled by the caller's context in the middle
		cctx, cancel := context.WithTimeout(ctx, time.Duration(1+r.IntN(5))*time.Millisecond)
		defer cancel()
		tx, err := pool.Begin(cctx)
		if err != nil {
			tally.expect(ctx, err)
			return
		}
		defer tx.Rollback(cctx)
		if _, err := tx.Exec(cctx, move, from, -amount); err != nil {
			tally.expect(ctx, err)
			return
		}
		if _, err := tx.Exec(cctx, "SELECT pg_sleep(0.01)"); err != nil {
			tally.expect(ctx, err)
			tally.rolledBack.Add(1)
			return
		}
		if _, err := tx.Exec(cctx, move, to, amount); err != nil {
			tally.expect(ctx, err)
			return
		}
		if err := tx.Commit(cctx); err != nil {
			tally.expect(ctx, err)
			return
		}
		tally.committed.Add(1)
	case 7: // rolled back on purpose, after work
		tx, err := pool.Begin(ctx)
		if err != nil {
			tally.expect(ctx, err)
			return
		}
		if _, err := tx.Exec(ctx, move, from, 1_000_000); err != nil {
			tally.expect(ctx, err)
		}
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, ErrTxClosed) {
			tally.expect(ctx, err)
		}
		tally.rolledBack.Add(1)
	case 8: // a statement error, and Commit on the failed transaction
		tx, err := pool.Begin(ctx)
		if err != nil {
			tally.expect(ctx, err)
			return
		}
		if _, err := tx.Exec(ctx, move, from, 1_000_000); err != nil {
			tally.expect(ctx, err)
			_ = tx.Rollback(ctx)
			return
		}
		if _, err := tx.Exec(ctx, "SELECT 1/0"); err == nil {
			tally.expect(ctx, errors.New("1/0 succeeded"))
		}
		switch err := tx.Commit(ctx); {
		case err == nil:
			tally.expect(ctx, errors.New("Commit after an error = nil, want ErrTxCommitRollback"))
		case !errors.Is(err, ErrTxCommitRollback):
			// A backend killed between the error and the COMMIT.
			tally.expect(ctx, err)
		}
		tally.rolledBack.Add(1)
	case 9: // a panic inside the transaction, recovered by the caller
		func() {
			defer func() { _ = recover() }()
			_ = BeginFunc(ctx, pool, func(tx *Tx) error {
				if _, err := tx.Exec(ctx, move, from, 1_000_000); err != nil {
					return err
				}
				panic("stress")
			})
		}()
		tally.rolledBack.Add(1)
	case 10: // a transaction opened by hand and given back unsettled
		conn, err := pool.Acquire(ctx)
		if err != nil {
			tally.expect(ctx, err)
			return
		}
		defer conn.Release() // must roll it back before the next caller
		if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
			tally.expect(ctx, err)
			return
		}
		if _, err := conn.Exec(ctx, move, from, 1_000_000); err != nil {
			tally.expect(ctx, err)
		}
		tally.rolledBack.Add(1)
	default: // a transaction that runs nothing, which sends nothing
		tx, err := pool.Begin(ctx)
		if err != nil {
			tally.expect(ctx, err)
			return
		}
		if err := tx.Commit(ctx); err != nil {
			tally.expect(ctx, err)
		}
	}
}

func stressSerializable(ctx context.Context, pool *Pool, table string, from, to, amount int) error {
	tx, err := pool.BeginTx(ctx, TxOptions{IsoLevel: Serializable})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var balance int64
	if err := tx.QueryRow(ctx, "SELECT balance FROM "+table+" WHERE id = $1", from).Scan(&balance); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE "+table+" SET balance = $2 WHERE id = $1", from, balance-int64(amount)); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "UPDATE "+table+" SET balance = balance + $2 WHERE id = $1", to, amount); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// stressOps is how many kinds of transaction stressTransfer runs.
const stressOps = 12

// stressLoad runs workers until ctx ends, each looping over random kinds of
// transaction, and returns once all have stopped.
func stressLoad(ctx context.Context, pool *Pool, table string, workers int, tally *stressTally) {
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(w), uint64(time.Now().UnixNano())))
			for ctx.Err() == nil {
				stressTransfer(ctx, pool, table, r.IntN(stressOps), r, tally)
			}
		})
	}
	wg.Wait()
}

// stressKiller terminates a random backend of the pool every period until ctx
// ends, and returns how many it killed.
func stressKiller(ctx context.Context, t *testing.T, period time.Duration) func() int {
	admin := stressAdmin(t)
	var killed atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer admin.Close(context.Background())
		tick := time.NewTicker(period)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			var ok bool
			err := admin.QueryRow(ctx, `SELECT coalesce(bool_or(pg_terminate_backend(pid)), false) FROM (
				SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND pid <> pg_backend_pid()
				ORDER BY random() LIMIT 1) s`, stressApp).Scan(&ok)
			if err == nil && ok {
				killed.Add(1)
			}
		}
	}()
	return func() int { <-done; return int(killed.Load()) }
}

// stressWatch samples how many sessions the pool has on the server until ctx
// ends, and returns the most it saw.
func stressWatch(ctx context.Context, t *testing.T) func() int {
	admin := stressAdmin(t)
	var most atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer admin.Close(context.Background())
		for ctx.Err() == nil {
			var n int64
			if err := admin.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1", stressApp).Scan(&n); err == nil && n > most.Load() {
				most.Store(n)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	return func() int { <-done; return int(most.Load()) }
}

// stressHeap is the heap in use once collected.
func stressHeap() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// stressCheck checks what must hold once the load has stopped.
func stressCheck(t *testing.T, pool *Pool, table string, tally *stressTally) {
	t.Helper()
	tally.mu.Lock()
	for _, err := range tally.unexpected {
		t.Errorf("unexpected error: %v", err)
	}
	t.Logf("committed %d, rolled back %d, serialization retries %d, errors by kind %v",
		tally.committed.Load(), tally.rolledBack.Load(), tally.retried.Load(), tally.errs)
	tally.mu.Unlock()
	if tally.committed.Load() == 0 {
		t.Error("no transaction committed")
	}

	admin := stressAdmin(t)
	defer admin.Close(context.Background())
	var sum, n int64
	if err := admin.QueryRow(context.Background(), "SELECT sum(balance), count(*) FROM "+table).Scan(&sum, &n); err != nil {
		t.Fatalf("sum: %v", err)
	}
	if want := int64(stressAccounts * stressStart); sum != want || n != stressAccounts {
		t.Errorf("accounts sum to %d over %d rows, want %d over %d: a transaction was half applied", sum, n, want, stressAccounts)
	}

	deadline := time.Now().Add(5 * time.Second)
	for pool.Stat().AcquiredConns() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if s := pool.Stat(); s.AcquiredConns() != 0 || s.TotalConns() > stressMaxConns || s.TotalConns() < 0 {
		t.Errorf("after the load: %d in use, %d open, want none in use and at most %d open", s.AcquiredConns(), s.TotalConns(), stressMaxConns)
	}
	var stuck int
	if err := admin.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity
		WHERE application_name = $1 AND state LIKE 'idle in transaction%'`, stressApp).Scan(&stuck); err != nil {
		t.Fatalf("pg_stat_activity: %v", err)
	}
	if stuck != 0 {
		t.Errorf("%d of the pool's sessions are idle in a transaction", stuck)
	}
}

// TestStressConcurrentTransactions runs the mixed load, with backends killed
// under it, and checks that nothing was lost, leaked or left open.
func TestStressConcurrentTransactions(t *testing.T) {
	pool, table := stressPool(t)
	workers := stressWorkers(t)
	ctx, stop := context.WithTimeout(t.Context(), stressDuration(t))
	defer stop()
	sessions := stressWatch(ctx, t)
	killed := stressKiller(ctx, t, 50*time.Millisecond)
	before := runtime.NumGoroutine()
	heapBefore := stressHeap()
	tally := &stressTally{}
	finished := make(chan struct{})
	go func() {
		stressLoad(ctx, pool, table, workers, tally)
		close(finished)
	}()
	<-ctx.Done()
	select {
	case <-finished:
	case <-time.After(30 * time.Second):
		// A connection given back twice, or never, leaves callers waiting
		// for a slot for good.
		buf := make([]byte, 4<<20)
		t.Fatalf("workers still running 30s after the load stopped:\n%s", buf[:runtime.Stack(buf, true)])
	}
	// Memory a long run holds on to, once collected, would be a leak: a
	// connection's buffers, a Tx or Rows kept by the pool.
	if grown := int64(stressHeap()) - int64(heapBefore); grown > 32<<20 {
		t.Errorf("the heap grew by %d MiB over the run", grown>>20)
	} else {
		t.Logf("heap in use %d KiB before, grew by %d KiB", heapBefore>>10, grown>>10)
	}
	t.Logf("%d workers on %d connections, %d backends killed, at most %d sessions seen, goroutines %d before",
		workers, stressMaxConns, killed(), sessions(), before)
	// The watcher counts the admin connections' own sessions too: none, as
	// they carry no application_name of the pool's.
	if most := sessions(); most > stressMaxConns {
		t.Errorf("the server saw %d of the pool's sessions at once, more than MaxConns %d", most, stressMaxConns)
	}
	stressCheck(t, pool, table, tally)
}

// TestStressCloseUnderLoad closes the pool while workers are in the middle of
// transactions and waiting for connections: each must end promptly, the
// waiters with ErrPoolClosed, and no session may be left on the server.
func TestStressCloseUnderLoad(t *testing.T) {
	rounds := 3
	if d := stressDuration(t); d > 3*time.Second {
		rounds = int(d / time.Second)
	}
	for round := range rounds {
		pool, table := stressPool(t)
		ctx, stop := context.WithCancel(t.Context())
		tally := &stressTally{}
		finished := make(chan struct{})
		go func() {
			stressLoad(ctx, pool, table, stressWorkers(t), tally)
			close(finished)
		}()
		time.Sleep(time.Duration(50+rand.IntN(200)) * time.Millisecond)
		pool.Close()
		// Callers see ErrPoolClosed from now on, and the ones holding a
		// connection finish their transaction on it; let them run a moment.
		time.Sleep(50 * time.Millisecond)
		stop()
		select {
		case <-finished:
		case <-time.After(10 * time.Second):
			buf := make([]byte, 1<<20)
			t.Fatalf("round %d: workers still running 10s after Close:\n%s", round, buf[:runtime.Stack(buf, true)])
		}
		if _, err := pool.Begin(context.Background()); !errors.Is(err, ErrPoolClosed) {
			t.Errorf("round %d: Begin after Close = %v, want ErrPoolClosed", round, err)
		}
		tally.mu.Lock()
		for _, err := range tally.unexpected {
			t.Errorf("round %d: unexpected error: %v", round, err)
		}
		tally.mu.Unlock()
		if s := pool.Stat(); s.TotalConns() != 0 || s.AcquiredConns() != 0 {
			t.Errorf("round %d: after Close %d open, %d in use, want none", round, s.TotalConns(), s.AcquiredConns())
		}
		admin := stressAdmin(t)
		var left int
		deadline := time.Now().Add(5 * time.Second)
		for {
			if err := admin.QueryRow(context.Background(), "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1", stressApp).Scan(&left); err != nil {
				t.Fatal(err)
			}
			if left == 0 || time.Now().After(deadline) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		var sum int64
		if err := admin.QueryRow(context.Background(), "SELECT sum(balance) FROM "+table).Scan(&sum); err != nil {
			t.Fatal(err)
		}
		admin.Close(context.Background())
		if left != 0 {
			t.Errorf("round %d: %d of the pool's sessions still on the server after Close", round, left)
		}
		if sum != stressAccounts*stressStart {
			t.Errorf("round %d: accounts sum to %d, want %d", round, sum, stressAccounts*stressStart)
		}
	}
}

// BenchmarkPoolTxParallel runs small transactions, BEGIN, one statement and
// COMMIT, from many goroutines through a pool smaller than they are, the
// shape of the stress test without its disruption: its allocations and its
// mutex and block profiles are those of the pool's hot path under contention.
func BenchmarkPoolTxParallel(b *testing.B) {
	for _, conns := range []int32{4, 16} {
		b.Run("conns="+strconv.Itoa(int(conns)), func(b *testing.B) {
			url := os.Getenv("DATABASE_URL")
			if url == "" {
				b.Skip("DATABASE_URL not set")
			}
			config, err := ParsePoolConfig(url)
			if err != nil {
				b.Fatal(err)
			}
			config.MaxConns, config.MinConns = conns, conns
			pool, err := NewPoolConfig(context.Background(), config)
			if err != nil {
				b.Fatal(err)
			}
			defer pool.Close()
			ctx := context.Background()
			b.SetParallelism(8) // 8 goroutines per P, more than the pool holds
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				var n int
				for pb.Next() {
					tx, err := pool.Begin(ctx)
					if err != nil {
						b.Error(err)
						return
					}
					if err := tx.QueryRow(ctx, "SELECT $1::int", 7).Scan(&n); err != nil {
						b.Error(err)
					}
					if err := tx.Commit(ctx); err != nil {
						b.Error(err)
					}
				}
			})
		})
	}
}

// TestLivePoolTxAllocations pins what a transaction on a Pool allocates: the
// Tx it returns, and nothing for taking the connection or giving it back.
func TestLivePoolTxAllocations(t *testing.T) {
	pool := livePool(t, "", func(c *PoolConfig) { c.MaxConns, c.MinConns = 1, 1 })
	ctx := context.Background()
	args := []any{int64(7)}
	run := func() {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "SELECT $1::int8", args...); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	run()
	if allocs := testing.AllocsPerRun(200, run); allocs > 1 {
		t.Errorf("%v allocations per pooled transaction, want at most 1, the Tx", allocs)
	}
}
