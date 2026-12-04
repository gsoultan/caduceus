// tokio-postgres counterpart of caduceus/benchmarks/driver_test.go: one
// connection, one caller, the same SQL. Reports wall ns/op, client CPU ns/op
// and heap allocations per op.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio_postgres::{NoTls, Client, binary_copy::BinaryCopyInWriter, types::Type};
use futures_util::{pin_mut, future::try_join_all};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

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

fn cpu_ns() -> i64 {
    unsafe {
        let mut u: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut u);
        (u.ru_utime.tv_sec + u.ru_stime.tv_sec) as i64 * 1_000_000_000 + (u.ru_utime.tv_usec + u.ru_stime.tv_usec) as i64 * 1000
    }
}

async fn bench<F, Fut>(name: &str, mut f: F)
where F: FnMut(i64) -> Fut, Fut: std::future::Future<Output = ()> {
    for i in 0..200 { f(i).await; }
    // Run for ~2s like `-benchtime 2s`.
    let mut n: i64 = 0;
    let (a0, b0, c0, t0) = (ALLOCS.load(Ordering::Relaxed), BYTES.load(Ordering::Relaxed), cpu_ns(), Instant::now());
    while t0.elapsed() < Duration::from_secs(2) { for _ in 0..50 { f(n).await; n += 1; } }
    let el = t0.elapsed().as_nanos() as f64;
    let (a1, b1, c1) = (ALLOCS.load(Ordering::Relaxed), BYTES.load(Ordering::Relaxed), cpu_ns());
    let nf = n as f64;
    println!("{:<28} {:>9} {:>12.0} ns/op {:>12.0} cpu-ns/op {:>9.0} B/op {:>7.1} allocs/op",
        name, n, el / nf, (c1 - c0) as f64 / nf, (b1 - b0) as f64 / nf, (a1 - a0) as f64 / nf);
}

const ROWS_SQL: &str = "SELECT g, 'customer-' || g, now(), g * 1.5 FROM generate_series(1, $1::int4) AS g";

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let url = std::env::var("DATABASE_URL").unwrap().replace("?sslmode=disable", "");
    let (c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let c: &'static Client = Box::leak(Box::new(c));
    let only = std::env::args().nth(1).unwrap_or_default();
    let want = |n: &str| only.is_empty() || n.contains(&only);

    if want("QueryRow") {
        let st = c.prepare("SELECT $1::int8 + 1").await.unwrap();
        bench("QueryRow/tokio-postgres", |i| { let st = st.clone(); async move {
            let r = c.query_one(&st, &[&i]).await.unwrap(); let _v: i64 = r.get(0);
        }}).await;
    }
    if want("Rows100") {
        let st = c.prepare(ROWS_SQL).await.unwrap();
        bench("Rows100/tokio-postgres", |_| { let st = st.clone(); async move {
            let rows = c.query(&st, &[&100i32]).await.unwrap();
            let mut n = 0;
            for r in &rows {
                let _id: i32 = r.get(0); let _name: &str = r.get(1); let _at: DateTime<Utc> = r.get(2);
                let _amt: f64 = r.get::<_, Decimal>(3).to_f64().unwrap(); n += 1;
            }
            assert_eq!(n, 100);
        }}).await;
    }
    let table = format!("rust_bench_{}", std::process::id());
    c.batch_execute(&format!("CREATE UNLOGGED TABLE {table} (id int8, note text)")).await.unwrap();
    let insert = format!("INSERT INTO {table} VALUES ($1, $2)");
    let ins = c.prepare(&insert).await.unwrap();
    if want("Transaction") {
        bench("Transaction/tokio-postgres", |i| { let ins = ins.clone(); async move {
            c.batch_execute("BEGIN").await.unwrap();
            c.execute(&ins, &[&i, &"note"]).await.unwrap();
            c.batch_execute("COMMIT").await.unwrap();
        }}).await;
        bench("TransactionBatch10/tokio-postgres", |_| { let ins = ins.clone(); async move {
            c.batch_execute("BEGIN").await.unwrap();
            let futs: Vec<_> = (0..10i64).map(|i| { let ins = ins.clone(); async move { c.execute(&ins, &[&i, &"note"]).await } }).collect();
            try_join_all(futs).await.unwrap();
            c.batch_execute("COMMIT").await.unwrap();
        }}).await;
    }
    if want("Batch10") {
        let st = c.prepare("SELECT $1::int8 * 2").await.unwrap();
        bench("Batch10/tokio-postgres", |_| { let st = st.clone(); async move {
            let futs: Vec<_> = (0..10i64).map(|i| { let st = st.clone(); async move { c.query_one(&st, &[&i]).await } }).collect();
            for r in try_join_all(futs).await.unwrap() { let _v: i64 = r.get(0); }
        }}).await;
    }
    if want("Copy1000") {
        let notes: Vec<String> = (0..1000).map(|i| format!("row {i}")).collect();
        let notes: &'static Vec<String> = Box::leak(Box::new(notes));
        let cp: &'static str = Box::leak(format!("COPY {table} (id, note) FROM STDIN BINARY").into_boxed_str());
        bench("Copy1000/tokio-postgres", |_| async move {
            let sink = c.copy_in(cp).await.unwrap();
            let w = BinaryCopyInWriter::new(sink, &[Type::INT8, Type::TEXT]);
            pin_mut!(w);
            for (i, s) in notes.iter().enumerate() { w.as_mut().write(&[&(i as i64), s]).await.unwrap(); }
            assert_eq!(w.finish().await.unwrap(), 1000);
        }).await;
    }
    c.batch_execute(&format!("DROP TABLE {table}")).await.unwrap();
}
