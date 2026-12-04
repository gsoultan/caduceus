// mysql_async counterpart of caduceus/benchmarks/mysql_test.go.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use mysql_async::{prelude::*, Conn, Opts, TxOpts};
use chrono::NaiveDateTime;

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 { ALLOCS.fetch_add(1, Ordering::Relaxed); BYTES.fetch_add(l.size() as u64, Ordering::Relaxed); unsafe { System.alloc(l) } }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) { unsafe { System.dealloc(p, l) } }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 { ALLOCS.fetch_add(1, Ordering::Relaxed); BYTES.fetch_add(n as u64, Ordering::Relaxed); unsafe { System.realloc(p, l, n) } }
}
#[global_allocator]
static A: Counting = Counting;

fn cpu_ns() -> i64 { unsafe { let mut u: libc::rusage = std::mem::zeroed(); libc::getrusage(libc::RUSAGE_SELF, &mut u);
    (u.ru_utime.tv_sec + u.ru_stime.tv_sec) as i64 * 1_000_000_000 + (u.ru_utime.tv_usec + u.ru_stime.tv_usec) as i64 * 1000 } }

macro_rules! bench { ($name:expr, $conn:ident, $i:ident, $body:block) => {{
    let mut $i: i64 = 0;
    for _ in 0..200 { $body; $i += 1; }
    let (a0, b0, c0, t0) = (ALLOCS.load(Ordering::Relaxed), BYTES.load(Ordering::Relaxed), cpu_ns(), Instant::now());
    let mut n: i64 = 0;
    while t0.elapsed() < Duration::from_secs(2) { for _ in 0..50 { $body; $i += 1; n += 1; } }
    let el = t0.elapsed().as_nanos() as f64; let nf = n as f64;
    println!("{:<34} {:>8} {:>10.0} ns/op {:>10.0} cpu-ns/op {:>8.0} B/op {:>7.1} allocs/op", $name, n, el / nf,
        (cpu_ns() - c0) as f64 / nf, (BYTES.load(Ordering::Relaxed) - b0) as f64 / nf, (ALLOCS.load(Ordering::Relaxed) - a0) as f64 / nf);
}}}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let opts = Opts::from_url(&std::env::var("MYSQL_URL").expect("MYSQL_URL")).unwrap();
    let mut c = Conn::new(opts).await.unwrap();
    c.query_drop("DROP TABLE IF EXISTS rust_customers").await.unwrap();
    c.query_drop("CREATE TABLE rust_customers (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL, created DATETIME(6) NOT NULL, amount DOUBLE NOT NULL)").await.unwrap();
    let vals: Vec<String> = (1..=1000).map(|i| format!("({i}, 'customer-{i}', NOW(6), {i}.5)")).collect();
    c.query_drop(format!("INSERT INTO rust_customers VALUES {}", vals.join(","))).await.unwrap();

    bench!("MySQLQueryRow/mysql_async", c, i, {
        let r: Option<(i64, String, NaiveDateTime, f64)> = c.exec_first("SELECT id, name, created, amount FROM rust_customers WHERE id = ?", (i % 1000 + 1,)).await.unwrap();
        assert!(r.is_some());
    });
    bench!("MySQLRows1000Binary/mysql_async", c, i, {
        let mut n = 0;
        c.exec_map("SELECT id, name, created, amount FROM rust_customers WHERE id > ?", (0,), |(_a, _b, _c, _d): (i64, String, NaiveDateTime, f64)| { n += 1; }).await.unwrap();
        assert_eq!(n, 1000); let _ = i;
    });
    bench!("MySQLExec/mysql_async", c, i, {
        c.exec_drop("UPDATE rust_customers SET amount = ? WHERE id = ?", (i as f64, i % 1000 + 1)).await.unwrap();
    });
    bench!("MySQLTransaction/mysql_async", c, i, {
        let mut tx = c.start_transaction(TxOpts::default()).await.unwrap();
        let id = i % 1000 + 1;
        let a: Option<f64> = tx.exec_first("SELECT amount FROM rust_customers WHERE id = ?", (id,)).await.unwrap();
        tx.exec_drop("UPDATE rust_customers SET amount = ? WHERE id = ?", (a.unwrap() + 1.0, id)).await.unwrap();
        tx.commit().await.unwrap();
    });
    c.query_drop("DROP TABLE rust_customers").await.unwrap();
}
