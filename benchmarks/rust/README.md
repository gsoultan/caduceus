# Rust counterparts

The same workloads as `driver_test.go` and `mysql_test.go`, written against the
leading Rust drivers, so caduceus can be held to them: one connection, one
caller, the same SQL, and the same three numbers per operation — wall time,
client CPU (user + system, from `getrusage`) and heap allocations (a counting
global allocator).

    # PostgreSQL, tokio-postgres
    cd postgres && cargo run --release -- [QueryRow|Rows100|Transaction|Batch10|Copy1000]
    #   DATABASE_URL=postgres://user@127.0.0.1:5432/db

    # MySQL / MariaDB, mysql_async
    cd mysql && cargo run --release
    #   MYSQL_URL=mysql://user:pass@127.0.0.1:3306/db

Both run on tokio's current-thread runtime, the cheapest it has for a single
connection. Statements are prepared once and reused, as caduceus and pgx do
with their statement caches. These programs are not part of the Go module and
are never built by `go test`.
