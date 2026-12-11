# caduceus

A PostgreSQL driver for Go, written from the protocol up. Pure Go, standard
library only: no pgx, no pglogrepl. `go.mod` requires nothing. `caduceus` itself does
not use `database/sql`; package `caduceus/stdlib` is its driver for code that does.
Package `caduceus/mysql` is a MySQL and MariaDB driver built the same way; see
[MySQL and MariaDB](#mysql-and-mariadb). Package `caduceus/mssql` is one for
SQL Server and Azure SQL; see [SQL Server](#sql-server). Package
`caduceus/clickhouse` is one for ClickHouse; see [ClickHouse](#clickhouse).
Package `caduceus/mongo` is one for MongoDB, change streams included; see
[MongoDB](#mongodb). Package `caduceus/cassandra` is one for Apache Cassandra
and ScyllaDB; see [Cassandra and ScyllaDB](#cassandra-and-scylladb). Package
`caduceus/oracle` is one for Oracle Database,
LogMiner change data capture included; see [Oracle](#oracle). Package `caduceus/arangodb` is a client for
ArangoDB; see [ArangoDB](#arangodb). Package `caduceus/gremlin` is a client for
Gremlin servers such as JanusGraph and Neptune; see [Gremlin](#gremlin-janusgraph-gremlin-server-and-neptune). Package `caduceus/hive` is a client for
HiveServer2 and the Spark Thrift Server; see [Hive and Spark SQL](#hive-and-spark-sql). Package `caduceus/druid` is a client for
Apache Druid; see [Druid](#druid). Package `caduceus/redis` is a client for
Redis and Redis Stack vector search; see [Redis](#redis). Package `caduceus/pebble` opens
an embedded Pebble key-value store, a module of its own; see [Pebble](#pebble). Package `caduceus/qdrant` is a client for
the Qdrant vector database; see [Qdrant](#qdrant). Package `caduceus/milvus` is a client for
the Milvus vector database; see [Milvus](#milvus). Package `caduceus/weaviate` is a client for
the Weaviate vector database; see [Weaviate](#weaviate). Package `caduceus/elastic` is a client for
Elasticsearch and OpenSearch; see [Elasticsearch and OpenSearch](#elasticsearch-and-opensearch). Package `caduceus/trino` is a client for
Trino and PrestoDB; see [Trino and Presto](#trino-and-presto). Package `caduceus/nebula` is a client for
NebulaGraph; see [NebulaGraph](#nebulagraph). Package `caduceus/neo4j` is one
for Neo4j and Memgraph; see [Neo4j and Memgraph](#neo4j-and-memgraph). Package
`caduceus/cdc` is the change data capture interface they share.

```go
import "github.com/gsoultan/caduceus"

conn, err := caduceus.Connect(ctx, "postgres://app:secret@db:5432/app?sslmode=require", caduceus.Options{})
if err != nil {
	return err
}
defer conn.Close(ctx)

var name string
err = conn.QueryRow(ctx, "SELECT name FROM users WHERE id = $1", 42).Scan(&name)
```

## What it does

| | |
| :--- | :--- |
| **Connect** | URL or key=value strings, `PG*` environment variables, the password file, TLS by `sslmode` (`disable` … `verify-full`), SCRAM-SHA-256, MD5 and cleartext auth, Unix sockets. A SCRAM password goes through SASLprep as PostgreSQL prepares it, so one with full-width letters, a decomposed accent or a no-break space logs in as typed. Several hosts, `host=a,b port=5432,5433` or `postgres://a:5432,b:5433/db`, tried in order, each with its own `ConnectTimeout` and its certificate checked against its own name; a wrong password, a missing database or a missing privilege stops there. `target_session_attrs` = `read-write`, `read-only`, `primary`, `standby` or `prefer-standby`, judged from what PostgreSQL 14 and later report at login, without a round trip. Hooks on `wire.Config`: `DialFunc`, `LookupFunc`, `ValidateConnect`, `AfterConnect`, and `Fallbacks` set directly. `service=` reads the service file (`PGSERVICEFILE`, `~/.pg_service.conf`, then `PGSYSCONFDIR`). `channel_binding` (`disable`, `prefer`, `require`) binds SCRAM to the TLS connection as SCRAM-SHA-256-PLUS. `require_auth` limits the methods the server may ask for, refused before the password is sent. `sslnegotiation=direct` starts TLS at once with ALPN `postgresql` (PostgreSQL 17 and later). `sslpassword` decrypts a client key in OpenSSL's traditional encrypted format. Kerberos (`gss`, and `sspi` answered the same way) through `wire.Config.NewGSS`, which the separate module `caduceus/gss` fills on gokrb5, so caduceus itself still requires nothing; `krbsrvname` and `krbspn` name the server's principal. GSSAPI encryption in place of TLS with `gssencmode` (`prefer`, `require`), where the provider can wrap messages (`wire.GSSWrapper`, which `caduceus/gss` implements with RFC 4121 sealed tokens); `disable`, unlike libpq's default of `prefer`, unless the connection string asks. OAuth (`OAUTHBEARER`, PostgreSQL 18) through `wire.Config.OAuthToken`, a hook asked with `oauth_issuer`, `oauth_client_id`, `oauth_client_secret` and `oauth_scope` for the bearer token; how the token is got, a device flow or a client credentials grant, is the program's, and a token the server refuses fails with what the server said of it. `require_auth` knows `oauth`. `hostaddr` dials an address while the certificate and the password file go by `host`. `keepalives`, `keepalives_idle`, `keepalives_interval`, `keepalives_count` and, on Linux, `tcp_user_timeout` set the socket. `load_balance_hosts=random` shuffles the hosts and each host's addresses. `requirepeer` checks, on Linux, who the server on a Unix socket runs as, before anything is sent. `ssl_min_protocol_version` (TLSv1.2 by default, as in libpq) and `ssl_max_protocol_version`; `sslcrl` and `sslcrldir`, checked against every certificate of the chain, as OpenSSL checks them for libpq; `sslrootcert=system`, the system's roots, which as in libpq means `verify-full` and refuses a weaker `sslmode`; `sslsni=0`, whose name is still checked under `verify-full`, though not sent; `sslcertmode` (`disable`, `allow`, `require`); `sslkeylogfile`, opened per connection. `fallback_application_name`, and `PGOPTIONS`, `PGCLIENTENCODING`, `PGDATESTYLE`, `PGTZ`, `PGGEQO` and the `PG*` variable of every setting above; `requiressl`; `sslcompression`, accepted and ignored as libpq now does. None of these is sent to the server. `scram_client_key` and `scram_server_key` are refused by name |
| **Protocol** | 3.2 with PostgreSQL 18 and later, whose cancel key is up to 256 bytes where 3.0's is 4; 3.0 with an older server: PostgreSQL 9.3 to 17 offers 3.0 in a NegotiateProtocolVersion. Something in front of the server that knows only 3.0 and refuses 3.2 outright, such as PgBouncer before 1.24, is dialled once more asking for 3.0, which the connection then speaks; `max_protocol_version=3.0` saves that second dial, and `min_protocol_version=3.2` forbids it, failing with `ErrProtocolVersion` instead. A NegotiateProtocolVersion offering the version already in force, which some poolers send whatever they are asked for, changes nothing and the login goes on. A protocol violation names what the server sent and where: `protocol violation: the server sent CommandComplete ('C') before ReadyForQuery, during login`, not the bare `protocol violation`. `min_protocol_version` and `max_protocol_version` (`3.0`, `3.2`, `latest`) bound it, as in libpq 18 |
| **Query** | `Exec`, `Query`, `QueryRow`, `QueryInto`; parameters always bound server-side, never interpolated. `Exec` returns a `CommandTag`, whose `RowsAffected` counts the rows touched. Named arguments: pass `NamedArgs{"id": 42}` as the only argument and write `@id` in the SQL; `StrictNamedArgs` refuses a name that is missing or unused. Any `QueryRewriter` given as the only argument rewrites the statement first |
| **Results** | `CollectRows`, `AppendRows`, `CollectOneRow`, `CollectExactlyOneRow`, `ForEachRow`; rows into scalars (`RowTo`), maps (`RowToMap`) and structs by name or position (`RowToStructByName`, `…ByNameLax`, `…ByPos`, and `RowToAddrOf…` for pointers); `Rows.Values` decodes a row to Go values. `Options.ResultFormat` chooses the format each column is asked for in, for a caller that decodes `RawValues` itself |
| **Transactions** | `Begin`, `BeginTx` with isolation level, read-only and deferrable; nested transactions as savepoints; idempotent `Commit` / `Rollback`. `BeginFunc` and `BeginTxFunc` run a function in a transaction, committing on nil and rolling back on an error or a panic |
| **Batch** | `SendBatch`: any number of queries as one transaction, in at most two round trips when they fit a 32 KiB window and a window at a time beyond that. `Batch.Queue` builds one a statement at a time, each with a callback for its result, and `Batch.Run` sends it, as pgx's `Batch` does |
| **Pipeline** | `SendPipeline`: any number of statements sent without waiting for each reply, each failing on its own; inside a transaction, the fastest way to run many statements |
| **COPY** | `CopyFrom` streams rows in 64 KiB chunks, in binary where the column types allow it, from `CopyFromRows`, `CopyFromSlice`, `CopyFromFunc` or any `CopySource`. `Identifier{"public", "users"}.Sanitize()` quotes a qualified name. `CopyTo` streams a `COPY ... TO STDOUT` into an `io.Writer` and `CopyFromReader` a `COPY ... FROM STDIN` from an `io.Reader`, in any format |
| **Large objects** | `Tx.LargeObjects()`: `Create`, `Open`, `Unlink`, and a `LargeObject` that is an `io.Reader`, `io.Writer` and `io.Seeker`, with `Tell`, `Truncate` and an idempotent `Close` |
| **LISTEN/NOTIFY** | `WaitForNotification`, which never aborts a connection on timeout, or `wire.Config.OnNotification` to have each one handed over as it arrives. `wire.Config.OnNotice` gets the server's notices, such as `RAISE NOTICE` |
| **Tracing** | `Options.Tracer` takes a `QueryTracer`, told when each statement starts and ends, with the SQL, a copy of its arguments, the command tag and the error; a query ends when its rows do. A tracer that is also a `BatchTracer`, `CopyFromTracer`, `PrepareTracer` or `ConnectTracer` is told of those too, as in pgx. The context a start returns is the one the statement runs in, so a span carries through. Without a tracer it costs nothing: `QueryRow` stays at one allocation |
| **Health** | `Ping` makes a round trip; `CheckConn` makes none and waits for nothing, and finds a server that hung up or ended the session (FATAL 57P01, a shutdown) by looking at the socket, closing the connection if so |
| **Cancellation** | a context ending mid-query sends a CancelRequest and closes the connection; one already over before the query is sent sends nothing and leaves the connection open. With `wire.Config.CancelDelay` set, the connection is kept instead: the statement fails with the server's 57014 and the session, its transaction included, goes on, as a SQL console needs. The CancelRequest goes through `DialFunc` where that is set, as the connection did, and the exchange ends only once it is through, so a cancel never lands on the statement after. Until a connection has logged in, a message is held to a megabyte |
| **Pool** | `NewPool` / `NewPoolConfig`: a pool safe for concurrent use whose `Exec`, `Query`, `QueryRow`, `SendBatch`, `CopyFrom` and `Begin` hand back caduceus's own `*Rows`, `*Row`, `*Tx` and `*BatchResults`, so `CollectRows` and `BeginFunc` take a `*Pool` as they take a `*Conn`. `MaxConns`, `MinConns`, `MaxConnLifetime`, `MaxConnLifetimeJitter`, `MaxConnIdleTime`, `HealthCheckPeriod`, `AfterConnect` and `ResetQuery`, named as nextar names them; `pool_max_conns` and pgxpool's other URL settings are read. `Acquire` lends one connection until `Release`; `Stat` reports what pgxpool's did |
| **Prepared statements** | `Prepare` and `Tx.Prepare` return a `StatementDescription` (parameter OIDs, result fields); every way of running a statement runs a prepared one given its name, with no Parse; `Deallocate`, `DeallocateAll`. Kept apart from the statement cache, which never evicts them, and on the server whatever the options |
| **Statement cache** | LRU of server-side prepared statements, 64 by default. Off, for a pooler in transaction mode, nothing is kept on the server and a statement the connection has run before is still one round trip |
| **Types** | integers, floats, numeric (into `*big.Rat`, `*big.Float`, a float or a string, and from `*big.Rat` as its exact decimal), bool, text, bytea, uuid, date/time/timestamp/timestamptz/interval (the server's whole range, 4714 BC to 294276 AD; a `time.Time` outside it, or past 5874897 AD for a date, is refused with `codec.ErrOverflow` before it is sent, never wrapped around to another time), json/jsonb, enums and domains as their text; `inet`/`cidr` into `netip.Addr`, `netip.Prefix`, `net.IP` or `net.IPNet`, `macaddr` into `net.HardwareAddr`; arrays of every type, as slices, nested for more dimensions; `codec.Range[T]` and `codec.Multirange[T]` for the range types and your own; `codec.Hstore`; pgvector's `vector`, `halfvec` and `sparsevec` as `codec.Vector`, `codec.HalfVector` and `codec.SparseVector` (see [pgvector](#pgvector)); `codec.Bits` for bit and varbit; `codec.Point`, `Box`, `Lseg`, `Line`, `Circle`, `Path`, `Polygon`; `codec.CompositeFields` for a record or a composite type's row, in and out; `codec.Scanner` and `codec.Valuer` for your own types, and `codec.BinaryParam` for one that writes its own binary form; a pointer destination receives NULL. `TestLiveEveryTypeRoundTrips` holds every built-in type a value can be written in (75 of the 82; the rest are the planner's internal types), at its edges and in an array, to what the server itself prints: read into a string a value is the type's own output (a `real` its own shortest digits, a `time` of `24:00:00` as such), and read with `Values` and written back it is the same value. `Values` gives a json or jsonb number as a `json.Number`, its digits exactly as stored, never rounded through a `float64` |
| **Errors** | `*wire.Error` with the SQLSTATE and every field the server sends; classify by `SQLState()`, never by message text. `wire.SafeToRetry(err)` holds for what never reached the server: nothing of it was written, as for a busy or closed connection, a context already over, or arguments that do not fit, so running it again cannot run it twice. `wire.Timeout(err)` holds for a deadline, the context's or the socket's. A failed connect is a `*wire.ConnectError` naming host, port, user and database, never the password; a connection string that does not parse is `ErrInvalidConnString`, which never quotes it |
| **database/sql** | package `stdlib` registers the driver `caduceus`: `sql.Open("caduceus", dsn)`, or `stdlib.OpenDB(config, options)` from a `wire.Config`. Arguments are bound as caduceus binds them, so a slice is an array and a `driver.Valuer` is called, nil pointer as NULL; `$1` placeholders, or a `caduceus.NamedArgs` as the only argument for `@name`, and `sql.Named` refused. Columns come back as `int64`, `float64`, `bool`, `[]byte`, `time.Time`, and otherwise PostgreSQL's text as a `string` (numeric, uuid, interval, json, arrays). `BeginTx` maps the isolation levels PostgreSQL has and refuses the rest; `DB.Prepare` prepares on the server and `Stmt.Close` deallocates there. A connection the server ended while idle is found by `CheckConn` before it is handed out, so the caller gets a fresh one rather than the error. `sql.Conn.Raw` gives the `*caduceus.Conn` underneath, for COPY and batches |
| **Logical replication** | package `replication`: `ParseMessage` for every pgoutput message of protocol 1 to 4 (streamed, two-phase, origin, logical messages), XLogData, keepalives, `SendStandbyStatusUpdate`, LSNs, and the walsender commands `IdentifySystem`, `CreateReplicationSlot`, `DropReplicationSlot`, `ReadReplicationSlot`, `TimelineHistoryFile` and `StartReplication`, with `PgoutputOptions` for the plugin arguments. `SlotOptions.Failover` creates a logical slot PostgreSQL 17 and later can synchronize to a standby, so a consumer still finds its slot, at a position the standby has, after a promotion. A `Decoder` turns the messages into row changes: `Decode` as maps of strings, refusing streamed and two-phase transactions with `ErrUnsupportedMessage` rather than misreading them, and `DecodeEvent` as positional columns aliasing the record, allocating nothing, following streamed transactions (protocol 2 to 4) chunk by chunk with their subtransaction aborts, and naming each column's type in `Relation.Types` for binary values; and `Decoder.CommitEnd` is the one position safe to confirm once a transaction's changes are handled: a change's own record position is not, because pgoutput sends transactions in commit order. Slot names are checked against `ValidSlotName`, literals go through the replication grammar's `QuoteLiteral`. `BaseBackup` takes a physical base backup with `BASE_BACKUP` (PostgreSQL 15 and later), on a `replication=true` connection: every option (label, fast checkpoint, WAL, rate limit, tablespace map, checksums, manifest, server-side gzip, lz4 or zstd, target `client`, `server` or `blackhole`, progress), each archive and the manifest written to an `io.WriteCloser` the caller opens for it, and the start and end positions and tablespaces returned. A writer that fails cancels the backup on the server instead of reading it through, and leaves the connection usable. |
| **CDC** | `replication.NewSource` reads a logical replication slot through pgoutput as a `cdc.Source` and `cdc.Acker`: inserts, updates, deletes and truncates with values decoded to Go types, the key from the replica identity, and the commit LSN as the `Position` of each transaction's last change. `Ack` confirms a position in the standby status updates the source sends on its own, so the server can recycle WAL; `SourceOptions` creates the slot (temporary if asked) and resumes from a position. |

### pgvector

The pgvector extension's types are read and written as their text, whatever
OID the extension got in a given database. NaN, an infinity and an empty
vector are refused before anything is sent, as the server would refuse them.
Scanning into a vector with room reuses it, so a loop over rows allocates
nothing for it.

```go
_, err := conn.Exec(ctx, "INSERT INTO items (id, embedding) VALUES ($1, $2)", 1, codec.Vector{0.1, 0.2, 0.3})

rows, err := conn.Query(ctx, "SELECT id FROM items ORDER BY embedding <=> $1 LIMIT 5", query)
ids, err := caduceus.CollectRows(rows, caduceus.RowTo[int])

var v codec.Vector
err = conn.QueryRow(ctx, "SELECT embedding FROM items WHERE id = $1", 1).Scan(&v)

// sparsevec: zero-based indices here, one-based in pgvector's text.
sparse := codec.NewSparseVector([]float32{0, 1.5, 0, 0, -2}) // {2:1.5,5:-2}/5
```

`<->` (L2), `<#>` (negative inner product), `<=>` (cosine) and `<+>` (L1)
take any of them, and `CopyFrom` streams them. `codec.HalfVector` holds
half-precision values as `float32`; the server rounds what it is sent.

### Transactions

```go
tx, err := conn.Begin(ctx)
if err != nil {
	return err
}
defer tx.Rollback(ctx) // returns ErrTxClosed after Commit, and sends nothing

if _, err := tx.Exec(ctx, "UPDATE accounts SET balance = balance - $1 WHERE id = $2", 100, 1); err != nil {
	return err
}

// A nested transaction is a savepoint: rolling it back undoes only its own work,
// and the outer transaction stays usable even after an error inside it.
sp, err := tx.Begin(ctx)
if err != nil {
	return err
}
if _, err := sp.Exec(ctx, "INSERT INTO audit VALUES ($1)", "debit"); err != nil {
	_ = sp.Rollback(ctx)
} else if err := sp.Commit(ctx); err != nil {
	return err
}

return tx.Commit(ctx) // ErrTxCommitRollback if the server rolled it back instead
```

`BeginTx(ctx, caduceus.TxOptions{IsoLevel: caduceus.Serializable, ReadOnly: true})`
sets the characteristics. Only the declared isolation levels are accepted, since
the level is written into `BEGIN` rather than bound.

`Begin` sends nothing. `BEGIN` travels in front of the transaction's first
statement, in the same write, so a transaction takes one round trip fewer:
two for `BEGIN`, one statement and `COMMIT`, where three were sent. A
transaction that runs no statement sends nothing at all. The first statement
can be a batch or a copy as well: `BEGIN` goes in front of the batch, or of
whatever has to be described first. Only a pipeline of statements the
connection already knows sends `BEGIN` by itself, because its windows are
sent ahead of the answers.

The two share one fate. `BEGIN` is inside the statement's own Sync, or its own
Query string, and nothing else is sent until the server has answered for both.
So a `BEGIN` the server refuses, as it does a serializable one on a hot
standby, takes the statement down with it: the statement returns the server's
error without having run. From then until the transaction is settled, the `Tx`
and the connection itself return `ErrTxNotBegun` for everything, and
`conn.TxStatus()` reports a failed transaction. The caller believes one is
open, so nothing is let through to run, and commit, on its own.

PostgreSQL takes a transaction's snapshot at its first statement, not at
`BEGIN`, so what it sees is unchanged. Four things do differ from a `BEGIN`
sent at once:

- A connection that has died is found by the first statement rather than by
  `Begin`.
- `transaction_timestamp()` and `now()` are when that statement arrived.
- A `BEGIN` the server refuses is reported by the first statement, as above.
- A statement sent through `conn.Wire()` before the transaction's first
  statement runs outside the transaction: the protocol connection underneath
  knows nothing of a `BEGIN` still waiting.

A first statement the server cannot parse leaves what it always has, a
transaction open and failed for `Rollback` to end. Sent without arguments it
shares one string with `BEGIN`, and the server refuses such a string whole, so
it is sent again as its two parts. That is the one place the saved round trip
is paid back, and only on an error.

A `Tx` is spent once it is settled, a later transaction begins on its
connection, or the connection is unwound: every method then returns
`ErrTxClosed` and sends nothing, so a `Tx` kept past its transaction, or a
savepoint kept past the transaction around it, cannot act on a later one. A
transaction ended in SQL, by a `COMMIT` run as a statement, is not noticed,
and its `Tx` stays live.

A pool taking a connection back calls `conn.Unwind(ctx)`, which rolls back
whatever its caller left open, spends every `Tx` begun on it, and costs
nothing where the server has no transaction to end. `conn.TxStatus()` reports
a transaction begun and not yet sent as open, and one whose `BEGIN` was
refused as failed, so a pool that unwinds by that status catches both. Such a
pool still has to keep its own account of who holds a connection, because the
status of a transaction ended in SQL is idle.

### Results

```go
type User struct {
	ID    int64
	Login string  `db:"user_name"` // a tag names the column
	Email *string // NULL leaves it nil
	Audit         // embedded: its CreatedAt and CreatedBy are matched as User's own
}

rows, err := conn.Query(ctx, "SELECT id, user_name, email, created_at, created_by FROM users")
if err != nil {
	return err
}
users, err := caduceus.CollectRows(rows, caduceus.RowToStructByName[User])
```

Every collecting function closes the rows, whatever happens, so the connection
is free when it returns, and returns the error that ended them or the first one
the `RowToFunc` returned, with nothing collected. `CollectOneRow` takes the
first row and reads the rest off the connection undecoded; it and
`CollectExactlyOneRow` return `ErrNoRows` for none, and the latter
`ErrTooManyRows` for a second. `ForEachRow(rows, []any{&id, &name}, fn)` scans
each row into the same variables and returns the `CommandTag`.

| Function | Each row becomes |
| :--- | :--- |
| `RowTo[T]`, `RowToAddrOf[T]` | the one column scanned into a `T`, or a fresh `*T` |
| `RowToMap` | a fresh `map[string]any`, by column name, decoded as `Rows.Values` decodes it |
| `RowToStructByName[T]` | a struct, each column into the field of its name: its `db` tag exactly as written, or its Go name without regard to case or underscores, so `UserID` takes `user_id`. Every column needs a field and every field a column |
| `RowToStructByNameLax[T]` | the same, leaving a field without a column at its zero value |
| `RowToStructByPos[T]` | a struct, the n-th column into the n-th field; the counts must agree |
| `RowToAddrOfStruct…[T]` | a fresh `*T` of each of the three |

Only exported fields take columns and `db:"-"` skips one. An embedded struct is
flattened into its parent, tagged or not, as pgx flattens it, except that
`db:"-"` skips it too, where pgx flattens it regardless. A struct's own field
shadows an embedded one of the same name, as in Go: `type User struct{ Base; ID
int64 }` puts the `id` column into `User.ID`, and `Base.ID`, shadowed, is not
wanted a column of its own. Which field takes which column is derived once for
each struct type, mapping and set of column names, and kept for the next row
and the next query, in a cache safe for concurrent use. Only a mapping that
works is kept, a by-name one has no more names than its struct has fields, a
by-position one keeps no names, and the cache holds at most about 1024 of them
and 1 MiB of their column names: a program handed column names it does not
choose is never made to hold more, as the cache is emptied each time it fills.
`Values`, `RowToMap` and the scalar and struct functions all copy what they
keep, so what they return stays valid after the next row is read.

### Prepared statements

```go
sd, err := conn.Prepare(ctx, "user_by_id", "SELECT id, login FROM users WHERE id = $1")
// sd.ParamOIDs, sd.Fields: what the server said of the statement.
row := conn.QueryRow(ctx, "user_by_id", 42) // Bind and Execute, no Parse
```

The name stands in for the SQL in `Exec`, `Query`, `QueryRow`, `QueryInto`,
`SendBatch` and `SendPipeline`, on the connection and on a `Tx`. An empty name
names the statement by its text. Preparing a name again with the same text
costs nothing; with another text the server refuses it with 42P05, as in pgx,
and the statement already prepared under the name stays and keeps running by
it: `Deallocate` the name first to give it another text. A statement the server reports out of date, with
0A000 after a table changed under it, keeps failing until it is prepared
again, which then parses it afresh; the driver never closes it on its own.
`Deallocate` closes one, and is no error for a name not prepared;
`DeallocateAll` closes them all and forgets the statement cache as well.
Nothing bounds how many a connection holds: each costs memory in the client
and in the server backend, for every connection of a pool. SQL built at run
time belongs in the statement cache, which is capped, not in
`Prepare(ctx, "", sql)`, unless each such `Prepare` is paired with a
`Deallocate`.

The cache is separate: it names its statements itself, never evicts a
caller's and never takes a caller's name, even one that looks like its own.
A name longer than the server's 63 bytes, or one that is the SQL text, is
given a digest name on the server, which `StatementDescription.Name` reports.
Parse is not transactional: a statement prepared in a transaction that rolls
back stays prepared, and `Tx.Prepare` sends the transaction's waiting `BEGIN`
along with its Parse. Behind a pooler in transaction mode a statement lives on
one server connection only, so prepare and run it inside one transaction.

### Batch and COPY

```go
results, err := conn.SendBatch(ctx, []caduceus.Query{
	{SQL: "SELECT balance FROM accounts WHERE id = $1", Arguments: []any{1}},
	{SQL: "SELECT balance FROM accounts WHERE id = $1", Arguments: []any{2}},
})
if err != nil {
	return err
}
defer results.Close()
var a, b int64
if err := results.QueryRow().Scan(&a); err != nil {
	return err
}
if err := results.QueryRow().Scan(&b); err != nil {
	return err
}

n, err := conn.CopyFrom(ctx, []string{"public", "events"}, []string{"id", "kind"},
	caduceus.CopyFromRows([][]any{{1, "signup"}, {2, "login"}}))
```

`CopyFrom` takes two round trips whatever the number of rows. Outside a
transaction it runs in one of its own, so the copy is all or nothing and the
column types it was encoded for cannot change under it; inside one it is part
of yours. The rows go in
COPY's binary format, which the server reads without parsing, when every column
is an integer, float, bool, text, varchar, char, bytea, uuid, date, timestamp,
timestamptz, interval, json or jsonb, and in text when any column is something
else. A value only the server can read, such as the string `"42"` for an integer
column, is not refused: from that row on the rows go in text, as a second COPY
that commits or fails together with the first.

A copy of more than 64 KiB reads the server's replies on a goroutine of its own
while it writes, for `CopyFrom` and `CopyFromReader` alike. A server that
answers rows with notices, from a trigger that raises one per row, writes as
much as it reads, and a client that only wrote would leave both waiting on
each other until the deadline. Notices reach `wire.Config.OnNotice` from that
goroutine. Once the server has refused the copy, a duplicate key say, the rows
still to come are neither pulled from the source nor sent.

### Pipeline

A batch is one transaction: the first statement that fails ends it. A pipeline
sends its statements the same way, without waiting for each reply, but every
statement stands alone, so one that fails reports its error and the rest still
run.

```go
results, err := conn.SendPipeline(ctx, []caduceus.Query{
	{SQL: "INSERT INTO events (id, kind) VALUES ($1, $2)", Arguments: []any{1, "signup"}},
	{SQL: "INSERT INTO events (id, kind) VALUES ($1, $2)", Arguments: []any{1, "duplicate"}},
	{SQL: "INSERT INTO events (id, kind) VALUES ($1, $2)", Arguments: []any{2, "login"}},
})
if err != nil {
	return err
}
defer results.Close()
for range 3 {
	if _, err := results.Exec(); err != nil {
		log.Print(err) // the second insert; the third still ran
	}
}
```

Statements are sent a 32 KiB window at a time as their results are read, so a
pipeline of a million statements holds two windows of encoded messages, not a
million. `Close` runs and reads whatever was not read.

A batch larger than one window is sent the same way. Neither ever has more
unread by the server than a server's initial receive window, so the client is
never left writing to a server that has stopped reading because the client has
not read its replies, which is how a driver that sends everything first can
stall on a large batch.

Inside a transaction use `tx.SendPipeline`. There is nothing to isolate there,
since the first failure aborts the transaction whatever follows, so the server
is asked to answer a whole window at once instead of statement by statement.
That is the fastest way to run many different statements: a million inserts in
one transaction take a fifth of the client CPU of a pgx batch.

### Behind a pooler

A pooler in transaction mode, such as PgBouncer with `pool_mode = transaction`,
lends a client a server connection for one transaction at a time, and outside
a transaction that is for one Sync. A prepared statement lives on one server
connection, so the statement cache is only for a pooler that follows prepared
statements from one to the next, as PgBouncer does from 1.21 with
`max_prepared_statements` set. Behind any other, turn it off:

```go
conn, err := caduceus.Connect(ctx, dsn, caduceus.Options{StatementCacheCapacity: -1})
```

Or say so in the connection string, which is the only way through
`database/sql`: `statement_cache_capacity=0`, or a `default_query_exec_mode`
other than `cache_statement`, as written for pgx. `caduceus.ParseOptions`
reads them; `Connect`, `ParsePoolConfig` and the `stdlib` driver all do.

Nothing on the server then outlives a Sync. A statement is parsed into the
unnamed statement in the same Sync that binds and runs it, so it makes no
difference which server connection the pooler lends for it. A batch is one
Sync from end to end, and every statement of a pipeline has its own.

A statement the connection has run before is still one round trip. The first
time, the server is asked what the statement takes and returns, and the
connection remembers the answer, for 64 statements unless
`Options.DescriptionCacheCapacity` says otherwise; a negative capacity
remembers nothing and asks every time. What is remembered is held to the
server's word:

- The statement is parsed with the parameter types it was described with, so
  the server reads the arguments as they were encoded. A prepared statement
  keeps the types it was prepared with in just the same way.
- The server describes the columns again every time the statement runs, and
  they are compared with what was remembered. If a table was altered in
  between, the result is read as the server describes it now, and the
  statement is asked about afresh the next time. `Rows.Fields` asked for
  before the first `Next` reads as far as that description, which is already
  on its way, so the columns it gives are this execution's.
- The result was asked for in the formats that suited the columns
  remembered, so a column that changed type arrives in the format its old
  type was read in. A numeric, the commonest change, is read in binary as
  the server prints it. A type that cannot be read in that format is refused
  when it is scanned with `ErrResultChanged`, which says the statement ran:
  a write that returned it was made.
- An error before the server has bound the statement forgets the
  description: the server did not take the statement, or an argument, as
  encoded for the types remembered, whether it says so with class 42, an
  invalid value or a type that no longer exists. An argument that cannot be
  encoded for the type remembered does too. An error the statement raises as
  it runs is its own, and leaves the description be.

What this costs against the cache is the server's work, since an unnamed
statement is parsed and planned every time it runs. A pipeline outside a
transaction has every statement parsed for that reason, each being a Sync of
its own; in a batch, or in a pipeline inside a transaction, a run of the same
statement shares one Parse.

`Prepare` keeps its statement on the server whatever the options, so behind
such a pooler a prepared statement is safe only within the transaction that
prepared it: the next transaction may be lent another server connection,
which has no such statement or, worse, another client's of the same name.

## Concurrency

A `Conn` is one connection and belongs to one goroutine at a time; it has no
lock, because the protocol is a strict request/response sequence. A result not
read to its end keeps the connection busy, and the next call returns
`ErrConnBusy` rather than interleaving with it. For many goroutines, use a
`Pool`:

```go
pool, err := caduceus.NewPool(ctx, "postgres://app:secret@db:5432/app?pool_max_conns=20")
if err != nil {
	return err
}
defer pool.Close()

rows, err := pool.Query(ctx, "SELECT id, user_name, email FROM users")
if err != nil {
	return err
}
users, err := caduceus.CollectRows(rows, caduceus.RowToStructByName[User])

err = caduceus.BeginFunc(ctx, pool, func(tx *caduceus.Tx) error {
	_, err := tx.Exec(ctx, "UPDATE users SET seen_at = now() WHERE id = $1", 42)
	return err
})
```

Each call takes a connection and gives it back when its result is done with:
`Exec` at once, rows once read to the end or closed, a row once scanned, a
batch once closed, a transaction once settled. A connection given back with a
transaction open is rolled back, and one in the middle of a result, closed,
past `MaxConnLifetime` or whose `ResetQuery` failed is closed instead of kept.
One idle for more than a second is checked with `CheckConn` as it is handed
out, which costs no round trip. No more than `MaxConns` are ever open.

The pool is for one program. To bound connections across many, put a pooler
in front of the server: nextar's
[gpoolproxy](https://github.com/gsoultan/nextar/tree/main/examples/gpoolproxy),
or PgBouncer, in transaction mode. Both follow prepared statements from one
server connection to the next, so the default statement cache works through
them, as `TestLivePoolThroughPooler` checks with twelve pool connections on
three server connections; a pooler that does not needs
`Options.StatementCacheCapacity: -1`. A `SET` outside a transaction does not
survive such a pooler; use `SET LOCAL` inside one. For a pool across
databases other than PostgreSQL, or for change data capture, use
[nextar](https://github.com/gsoultan/nextar), which is built on caduceus.

## Performance

One connection, one caller, so each number is the driver's own cost per
operation with no pool or queueing in it. `database/sql` is measured twice, over
pgx's stdlib driver and over lib/pq, each with its pool held to one connection.
These are medians of three 3-second runs on PostgreSQL 16.15 over loopback TCP,
on a 4-vCPU 2.1 GHz Xeon, Go 1.26.5.

Wall time per operation:

| Workload | caduceus | pgx v5.10 | database/sql + pgx | database/sql + lib/pq |
| :--- | ---: | ---: | ---: | ---: |
| QueryRow, one int8 parameter | **49.2 µs** | 65.3 µs | 67.6 µs | 108 µs |
| QueryRow, nothing kept on the server ⁵ | **65.0 µs** | 80.2 µs | — | — |
| 100 rows × 4 typed columns | **171 µs** | 260 µs | 249 µs | 350 µs |
| BEGIN, INSERT, COMMIT | **122 µs** | 232 µs | 270 µs | 286 µs |
| BEGIN, batch of 10 inserts, COMMIT | **158 µs** | 264 µs | 910 µs ¹ | 1.33 ms ¹ |
| Batch of 10 selects | **79.4 µs** | 110 µs | 728 µs ¹ | 1.15 ms ¹ |
| COPY 1,000 rows | **1.96 ms** | 2.32 ms | — ² | 3.06 ms ³ |
| 1,000 inserts in one transaction | **3.05 ms** ⁴ | 4.80 ms ⁴ | 79 ms | 54 ms |
| Decode a pgoutput UPDATE (`DecodeEvent`, 0 allocs) | **0.09 µs** | 0.8 µs (pglogrepl, parse only) | — | — |
| Decode a pgoutput UPDATE to maps (`Decode`) | **1.0 µs** | 1.4 µs (pglogrepl) | — | — |

Wall time includes the server's share of every round trip, which no driver can
change. Client CPU per operation is the driver's own (`cpu-ns/op` in the
benchmark output, the process's user and system time):

| Workload | caduceus | pgx v5.10 | database/sql + pgx | database/sql + lib/pq |
| :--- | ---: | ---: | ---: | ---: |
| QueryRow | **31.0 µs** | 55.1 µs | 57.6 µs | 68.3 µs |
| QueryRow, nothing kept on the server | **36.0 µs** | 58.2 µs | — | — |
| 100 rows × 4 typed columns | **73.2 µs** | 168 µs | 153 µs | 203 µs |
| BEGIN, INSERT, COMMIT | **70.2 µs** | 182 µs | 227 µs | 219 µs |
| BEGIN, batch of 10 inserts, COMMIT | **76.6 µs** | 192 µs | 758 µs | 843 µs |
| Batch of 10 selects | **42.3 µs** | 87.1 µs | 622 µs | 723 µs |
| COPY 1,000 rows | **266 µs** | 650 µs | — | 1.19 ms |
| 1,000 inserts in one transaction | **544 µs** | 2.62 ms | 65 ms | 35 ms |

Memory allocated per operation:

| Workload | caduceus | pgx v5.10 | database/sql + pgx | database/sql + lib/pq |
| :--- | ---: | ---: | ---: | ---: |
| QueryRow | **263 B** · 1 alloc | 351 B · 5 | 759 B · 15 | 703 B · 17 |
| QueryRow, nothing kept on the server | **263 B** · 1 | 359 B · 6 | — | — |
| 100 rows × 4 typed columns | **1.9 KiB** · 105 | 11 KiB · 662 | 8.2 KiB · 525 | 12 KiB · 623 |
| BEGIN, INSERT, COMMIT | **55 B** · 1 | 192 B · 6 | 724 B · 16 | 767 B · 17 |
| BEGIN, batch of 10 inserts, COMMIT | **440 B** · 4 | 6.2 KiB · 116 | 2.9 KiB · 70 | 4.0 KiB · 98 |
| Batch of 10 selects | **2.6 KiB** · 12 | 6.7 KiB · 161 | 7.3 KiB · 140 | 6.7 KiB · 160 |
| COPY 1,000 rows | **720 B** · 21 | 115 KiB · 43 | — | 221 KiB · 4,027 |
| 1,000 inserts in one transaction | **536 B** · 8 | 809 KiB · 9,037 | 252 KiB · 6,033 | 204 KiB · 7,014 |

¹ database/sql has no batch, so the ten queries run one after another.
² pgx's database/sql driver has no COPY.
³ lib/pq's `CopyIn`, which needs a transaction around it.
⁴ `tx.SendPipeline` for caduceus, `SendBatch` for pgx.
⁵ The statement cache off, as behind a pooler in transaction mode: one round
trip, its description remembered on the client. pgx's fastest such mode,
`QueryExecModeCacheDescribe`, is the one shown; `QueryExecModeExec` takes
83.0 µs, and caduceus remembering nothing, asking every time, 120 µs.

database/sql over caduceus's own driver, `caduceus/stdlib`, measured the same
way in three 3-second runs on PostgreSQL 16.15, Go 1.27.4, each cell wall time ·
client CPU · memory allocated, against database/sql over pgx in the same runs:
QueryRow 44–45 µs · 30–31 µs · 703 B · 12 allocs against 61–63 µs · 53–56 µs ·
775 B · 15; BEGIN, INSERT, COMMIT 139–144 µs · 123–128 µs · 672 B against
203–231 µs · 187–211 µs · 740 B; 100 rows of four columns 147–155 µs ·
79–86 µs · 2.4 KiB · 116 allocs against 176–231 µs · 119–151 µs · 8.2 KiB ·
525. The driver implements `driver.RowsColumnScanner`, which database/sql
uses from Go 1.27 on: a column scanned into an `int64`, `int`, `int32`,
`float64`, `bool`, `[]byte`, `time.Time`, `string` or their `sql.Null`
types, and a numeric into a `float64` or `int64`, is decoded straight into
the destination, never boxed into a `driver.Value`, so the only allocation
left in such a row is the string it returns. Any other destination,
`sql.RawBytes` and `*any` among them, and every NULL, gets database/sql's own
conversion of the value `Next` would have given, and a test holds the two
paths to the same result, column type by destination type, against a real
server. caduceus called directly allocates 1.9 KiB · 105 for the same rows.

### A million rows

Each cell is wall time · client CPU · memory allocated, for one pass over a
million rows: reading four typed columns, copying two columns in, and inserting
two columns with a statement per row in one transaction. Means of five passes
on the same machine.

| Workload | caduceus | pgx v5.10 | database/sql + pgx | lib/pq |
| :--- | ---: | ---: | ---: | ---: |
| Read 1M rows | **559 ms** · **273 ms** · **15 MiB** | 646 ms · 627 ms · 106 MiB | 654 ms · 586 ms · 86 MiB | 818 ms · 808 ms · 125 MiB |
| COPY 1M rows | **216 ms** · **46 ms** · **57 KiB** | 263 ms · 114 ms · 319 KiB | — | 354 ms · 437 ms · 153 MiB ³ |
| 1M inserts in one transaction | **2.56 s** · **0.48 s** · **70 KiB** ⁴ | 3.74 s · 2.27 s · 932 MiB ⁴ | 71.3 s · 59.1 s · 244 MiB | 54.2 s · 35.4 s · 206 MiB |

Reading and copying a million rows take as long as the server takes to produce
or store them: a client that discards the rows of that read without decoding
them is no faster, at 620 to 690 ms. On wall time the three fastest are close
there. What a driver decides is what the client spends
on its side, and caduceus spends about half the CPU of the next and a fraction
of the memory.

Profiled, about 80% of caduceus's client CPU on a single query is the kernel's
`write` and `read` and the Go runtime waking for them; the driver's own code,
decoding included, is under a fifth.

### A replication backlog

A logical slot holding a million changes, 500,000 rows each inserted and then
updated, drained through pgoutput and parsed message by message, the position
confirmed once a second. Six iterations on PostgreSQL 16, Go 1.27.4, the same
machine:

| | caduceus `DecodeEvent` | caduceus `ParseMessage` | pglogrepl over pgx v5.10 |
| :--- | ---: | ---: | ---: |
| Changes a second | 383,000–446,000 | 406,000–425,000 | 386,000–426,000 |
| Client CPU per change | **0.81–0.95 µs** | 1.08–1.13 µs | 2.96–3.12 µs |
| Memory per change | **0.2 B** · 0.002 allocs | 208 B · 3 allocs | 1,359 B · 27 |

(Six iterations each, PostgreSQL 16, 4 vCPU; the `DecodeEvent` column covers
both text and `Binary` with `Streaming` on, which measured the same here.)

The rate is the walsender's: it decodes the WAL at about that speed whatever
reads it. What a reader can do is not slow it down. A walsender sends every
message as it decodes it, and a reader that keeps up was woken for each, some
860,000 reads for the million: that took four times the CPU and slowed the
walsender, which wakes the reader each time, to about 165,000 changes a second. While
a replication stream runs at 4 MiB a second or faster, caduceus now raises the
socket's receive low-water mark under it, as it does under a long result, so
the reader is woken per 64 KiB, about 35,000 reads for the million. Within 2 ms of
the stream pausing the mark comes down again, so a change made after a backlog
still arrives at once, and a stream slower than that, a live one, is never held
back at all. `Config.NoStreamWatermark` turns it off.

On disk, a program that connects and runs one query builds to 5.2 MiB with
caduceus, against 8.8 MiB with pgx, 8.9 MiB with database/sql over pgx and
5.3 MiB with database/sql over lib/pq (linux/amd64, `CGO_ENABLED=0`,
`-trimpath -ldflags='-s -w'`).

Reproduce with:

```bash
cd benchmarks
DATABASE_URL='postgres://…' go test -run='^$' -bench=. -benchtime=3s -count=3 ./
DATABASE_URL='postgres://…' CADUCEUS_BENCH_1M=1 go test -run='^$' -bench=Million -benchtime=5x -timeout=0 ./
DATABASE_URL='postgres://…' CADUCEUS_BENCH_CDC=1 go test -run='^$' -bench=CDCDrain -benchtime=3x -timeout=0 ./   # wal_level=logical
```

The benchmarks are a module of their own, so pgx, pglogrepl and lib/pq never
reach an application that imports caduceus.

## MySQL and MariaDB

Package `caduceus/mysql` is a MySQL and MariaDB driver built the same way:
from the protocol up, standard library only, in the same module, so it adds
nothing to `go.mod`. `caduceus/mysql/stdlib` is its `database/sql` driver,
registered as `caduceus-mysql`.

```go
import "github.com/gsoultan/caduceus/mysql"

conn, err := mysql.Connect(ctx, "mysql://app:secret@db:3306/app?tls=verify-full")
if err != nil {
	return err
}
defer conn.Close(ctx)

var name string
err = conn.QueryRow(ctx, "SELECT name FROM users WHERE id = ?", 42).Scan(&name)
```

| | |
| :--- | :--- |
| **Connect** | `mysql://` and `mariadb://` URLs, and go-sql-driver/mysql's DSN form (`user:pass@tcp(host:3306)/db?…`, `unix(/path)`), so a program can switch drivers without rewriting its configuration; go-sql-driver parameters that mean nothing here, such as `parseTime`, are accepted and ignored, and any parameter the driver does not know is a session variable, set once after login. TLS by `tls` = `disable`, `preferred` (the default, as for the MySQL clients), `required`, `verify-ca` or `verify-full`, or any `*tls.Config`. `caching_sha2_password` (MySQL 8's default) with its fast path and its full login: the password over TLS or a Unix socket, or RSA-encrypted with `ServerPublicKey` or, when `allowPublicKeyRetrieval` says so, a key the server is asked for. `mysql_native_password` (MariaDB's default), `sha256_password`, and `mysql_clear_password` only when allowed and only over TLS. Auth switch requests are followed. A connection string that does not parse never quotes its password in the error |
| **Query** | `Exec`, `Query`, `QueryRow`. Without arguments, one `COM_QUERY` in the text protocol. With arguments, the statement is prepared once per connection and kept in an LRU cache of 256, so every later run is one `COM_STMT_EXECUTE`: one round trip, the arguments bound by the server and never interpolated, rows in the binary protocol. go-sql-driver, by default, prepares, executes and closes on every call. A statement the server has dropped behind the cache's back, as `COM_RESET_CONNECTION` does, is prepared again and run once more. `statementCacheCapacity=-1` keeps nothing, for a proxy that may route every statement elsewhere. The column descriptions the server repeats with every execution are compared, not parsed again |
| **Results** | `Scan` into the integers, floats, `string`, `[]byte`, `sql.RawBytes`, `bool`, `time.Time`, `time.Duration` (for `TIME`), `any`, the `sql.Null` types, any `sql.Scanner`, a pointer to any of those for NULL, and types defined over a basic kind. Reading a row allocates nothing but the strings and byte slices the caller asks for. `NextResultSet` for a `CALL` that returns several results. `Columns` describe type, flags, collation, length and decimals; `RawValues` gives the bytes as they came |
| **Collect** | `CollectRows`, `AppendRows`, `CollectOneRow`, `CollectExactlyOneRow`, `ForEachRow`; rows into scalars (`RowTo`), maps (`RowToMap`) and structs by name or position (`RowToStructByName`, `…ByNameLax`, `…ByPos`, and `RowToAddrOf…` for pointers), matched as package caduceus matches them |
| **Transactions** | `Begin`, `BeginTx` with an isolation level and `READ ONLY`. The `START TRANSACTION` goes out in the same write as the transaction's first statement, so beginning costs no round trip, and a transaction that runs nothing sends nothing. `Begin` on a connection with a transaction open is refused: a second `START TRANSACTION` would commit the first. `Rollback` is safe to defer. `BeginFunc` and `BeginTxFunc` run a function in a transaction, committing on nil and rolling back on an error or a panic |
| **Cancellation** | a context's deadline is the socket's, and cancelling the context interrupts the socket; the connection, mid-reply, is then closed. A context that cannot be cancelled costs nothing |
| **Pooling** | `ResetSession` runs `COM_RESET_CONNECTION` and empties the statement cache to match; `Busy`, `InTransaction` and `IsClosed` say whether a connection can be handed to the next caller. `Config.Copy` for a pool that parses once |
| **Pool** | `NewPool` / `NewPoolConfig`: a pool safe for concurrent use whose `Exec`, `Query`, `QueryRow`, `Begin`, `BeginFunc` and `Ping` hand back the package's own `*Rows`, `*Row` and `*Tx`. A connection goes back when its rows end or are closed, its row is scanned, or its transaction settles. One given back with a transaction open is reset with `COM_RESET_CONNECTION`, which rolls it back; any other goes back as it is, at no round trip. `MaxConns`, `MinConns`, `MaxConnLifetime`, `MaxConnIdleTime`, `HealthCheckPeriod` and `AfterConnect`, named and defaulted as package caduceus's; `pool_max_conns` and the other `pool_*` parameters are read rather than set as session variables. `Acquire` lends one connection until `Release`; `Stat` reports as pgxpool's did |
| **Tracing** | `Config.Tracer` takes a `QueryTracer`, told when each statement `Exec`, `Query` and `QueryRow` run starts and ends, with the SQL, a copy of its arguments, the rows changed and the error; a query ends when its rows do. A transaction's `COMMIT` and `ROLLBACK`, and the statements the driver runs itself, are not traced. Without a tracer it costs nothing |
| **database/sql** | `sql.Open("caduceus-mysql", dsn)` or `sql.OpenDB(stdlib.NewConnector(config))`. From Go 1.27 the driver implements `driver.RowsColumnScanner`, so database/sql hands each destination to the driver, which decodes into it directly instead of boxing every value into a `driver.Value`: a row of an int, a string, a time and a float costs one allocation, the string, where it costs nearly five through go-sql-driver. `sql.Conn.Raw` gives the `*mysql.Conn` |
| **Errors** | `*mysql.Error` with the error code and SQLSTATE, and constants for the codes callers branch on, such as `ErrCodeDuplicateEntry` and `ErrCodeDeadlock`; classify by code, never by message |
| **Bounded** | a packet is held to `maxAllowedPacket` (64 MiB) and a result to 65,535 columns, so a hostile server cannot make the driver allocate without limit; every parser of what comes off the network is fuzzed |
| **Binary log (CDC)** | `Conn.StartBinlogDump` makes the connection a replica: `COM_REGISTER_SLAVE`, then `COM_BINLOG_DUMP` from a file and position or `COM_BINLOG_DUMP_GTID` from a MySQL GTID set (MariaDB's GTID position through `@slave_connect_state`), with heartbeats and a non-blocking mode that ends at the last event. `Conn.ReadBinlogEvent` returns each event. Package `caduceus/mysql/binlog` decodes them with no connection of its own, as package `replication` does for PostgreSQL: a `Decoder` verifies and strips CRC32 checksums, follows rotations, and returns typed events (format description, rotate, query, XID, table map, rows, MySQL and MariaDB GTIDs, heartbeats, rows queries). Rows events of both versions become `Before` and `After` images, a Go value per column: every integer signed or unsigned, floats, `DECIMAL` exact as text, every temporal type in the server's text form with its fraction, strings and bytes told apart by collation, `ENUM` and `SET` by label, `BIT`, `GEOMETRY`, and MySQL's binary `JSON` turned back into JSON text. With `binlog_row_metadata=FULL` a `Table` names its columns and primary key. `Decoder.Position` and `Decoder.GTIDSet` move only when a transaction ends, so either resumes a new stream without replaying or skipping half of one. Compressed transactions, partial JSON updates and MariaDB's compressed events are refused with `ErrUnsupported` rather than misread. `mysql.ConnectCDC` reads the same stream as a `cdc.Source`: inserts, updates, deletes, `TRUNCATE` and DDL as `cdc.Change`s with values by column name and the primary key, names and keys read from `information_schema` when the log does not carry them, and on the last change of each transaction a `Position`, a file and offset or a GTID set, that resumes after it |

Not yet: `LOAD DATA LOCAL INFILE` (refused, and not offered to the server),
compression, server-side cursors, and the `client_ed25519`, PAM and GSSAPI
login plugins.

### Performance against go-sql-driver/mysql

The same rules as above: one connection, one caller, `database/sql` held to one
connection. go-sql-driver/mysql v1.10 runs twice, as configured by default and
with `interpolateParams=true`, its fastest mode, where it formats the
arguments into the SQL text client-side; caduceus never interpolates. Medians
of three 3-second runs against MySQL 8.4 over loopback TCP without TLS, on the
4-vCPU 2.1 GHz Xeon, Go 1.27.4, the server writing its log without an fsync
per commit so that the disk does not drown the drivers' difference. Each cell
is wall time · client CPU · allocations.

| Workload | caduceus | database/sql + caduceus | go-sql-driver | go-sql-driver, interpolateParams |
| :--- | ---: | ---: | ---: | ---: |
| QueryRow by primary key, one argument | **107 µs** · 42.6 µs · 2 | 115 µs · 47.9 µs · 9 | 250 µs · 96.5 µs · 28 | 134 µs · 52.7 µs · 26 |
| 10 rows, one argument | 132 µs · 50.3 µs · 11 | **128 µs** · 52.1 µs · 17 | 285 µs · 105 µs · 62 | 156 µs · 59.6 µs · 60 |
| 1,000 rows, text | 911 µs · 268 µs · 1,015 | **907 µs** · 472 µs · 1,020 | 1034 µs · 745 µs · 4,763 | 1093 µs · 787 µs · 4,763 |
| 1,000 rows, binary | **605 µs** · 203 µs · 1,001 | 692 µs · 399 µs · 1,007 | 1023 µs · 659 µs · 4,767 | 1245 µs · 867 µs · 4,765 |
| UPDATE by primary key, two arguments | **131 µs** · 45.5 µs · 1 | 139 µs · 49.1 µs · 4 | 291 µs · 101 µs · 13 | 151 µs · 51.9 µs · 11 |
| BEGIN, SELECT, UPDATE, COMMIT | **408 µs** · 154 µs · 6 | 516 µs · 278 µs · 28 | 879 µs · 397 µs · 48 | 595 µs · 295 µs · 43 |

The rows are `SELECT id, name, created, amount`: an `INT`, a `VARCHAR`, a
`DATETIME(6)` and a `DOUBLE`. "Text" has no arguments, so every driver reads
it in the text protocol; "binary" has one, and is read in the binary protocol
by caduceus and default go-sql-driver, and in text by go-sql-driver
interpolating. The transaction is a read and an update between `BEGIN` and
`COMMIT`. MariaDB 11.8 gives the same picture: caduceus, called directly or
through database/sql, ahead of go-sql-driver in both configurations on every
row.

```bash
MYSQL_DSN='root:root@tcp(127.0.0.1:3306)/app?tls=false' go test -run='^$' -bench=MySQL ./benchmarks
```

## SQL Server

Package `caduceus/mssql` is a Microsoft SQL Server and Azure SQL driver built
the same way: TDS 7.4 from the protocol up, standard library only, in the same
module, so it adds nothing to `go.mod`. `caduceus/mssql/stdlib` is its
`database/sql` driver, registered as `caduceus-sqlserver`.

```go
import "github.com/gsoultan/caduceus/mssql"

conn, err := mssql.Connect(ctx, "sqlserver://app:secret@db:1433?database=shop&encrypt=true")
if err != nil {
	return err
}
defer conn.Close(ctx)

var name string
err = conn.QueryRow(ctx, "SELECT name FROM users WHERE id = @p1", 42).Scan(&name)
```

| | |
| :--- | :--- |
| **Connect** | go-mssqldb's `sqlserver://` URL and the ADO.NET `server=host,1433;user id=…;password=…` form, so a program can switch drivers without rewriting its configuration. SQL Server logins. `encrypt=true` puts the whole connection under TLS, `false` (the default) the login alone, so the password never crosses the network in the clear, and `disable` nothing; the server's certificate is verified, even for the login alone, unless `TrustServerCertificate=true`, as a self-signed one needs, and `Config.TLS` takes any `*tls.Config`. TLS rides inside the PRELOGIN packets as the protocol has it. The packet size asked for is 32,767, which saves a header and a read for every 4 KiB of a large result. A named instance needs its port: the driver does not ask the browser service |
| **Query** | `Exec`, `Query`, `QueryRow`; arguments are `@p1`, `@p2` and so on, or `mssql.NamedArg` (`sql.Named` through database/sql). Without arguments, one SQL batch. With them, the statement is prepared with `sp_prepexec`, which runs it in the same round trip, and kept in an LRU cache of 256, so every later run is `sp_execute` on the handle: the SQL text not sent again, the arguments bound by the server and never interpolated. go-mssqldb sends `sp_executesql` with the text every time. A statement the cache lets go of is unprepared at the head of the next RPC, at no round trip of its own; one the server has dropped is prepared again and run once more. `statementCacheCapacity=-1` keeps nothing and runs `sp_executesql`. The column descriptions the server repeats with every execution are compared, not parsed again |
| **Types** | every type: the integers, `bit`, `real` and `float`, `decimal` and `numeric` to 38 digits, `money`, `date`, `time`, `datetime`, `smalldatetime`, `datetime2`, `datetimeoffset`, `char`, `varchar`, `nchar`, `nvarchar`, `text`, `ntext`, `binary`, `varbinary`, `image`, the `(max)` types in chunks, `uniqueidentifier`, `xml` and `sql_variant`. `varchar` in a code page 1252 collation, the default, or a `_UTF8` one is read as text; another code page is refused rather than misread. Arguments: the Go integers (`bigint`, an `int32` as `int`, a `uint64` beyond `int64` as `decimal(20,0)`), floats, `bool`, `string` (`nvarchar(4000)` or `nvarchar(max)`), `[]byte`, `time.Time` (`datetime2(7)`, wall time in `Config.Location`), `mssql.DateTimeOffset` (`datetimeoffset(7)` with the value's own offset, as go-mssqldb sends every `time.Time`), `nil`, any `driver.Valuer`, pointers, and types defined over a basic kind |
| **Results** | `Scan` into the integers, floats, `string`, `[]byte`, `sql.RawBytes`, `bool`, `time.Time`, `any`, the `sql.Null` types, any `sql.Scanner`, a pointer to any of those for NULL, and types defined over a basic kind. Reading a row allocates nothing but the strings and byte slices the caller asks for. `NextResultSet` for a batch that returns several results. An error in the middle of the rows is `Err`'s. `RowsAffected`, once the rows are read or closed, sums what every statement of the batch changed, a `SELECT`'s rows not among them. `Config.OnNotice` is given each informational message, what `PRINT` writes and `RAISERROR` below severity 11, the login's own excepted |
| **Collect** | `CollectRows`, `AppendRows`, `CollectOneRow`, `CollectExactlyOneRow`, `ForEachRow`; rows into scalars (`RowTo`), maps (`RowToMap`) and structs by name or position (`RowToStructByName`, `…ByNameLax`, `…ByPos`, and `RowToAddrOf…` for pointers), matched as package caduceus matches them: a `db` tag exactly, a Go name without regard to case or underscores, embedded structs flattened, the match derived once per struct and set of columns |
| **Transactions** | `Begin`, `BeginTx` with an isolation level, `SNAPSHOT` among them; the level outlives a transaction in SQL Server, so it is set back to `READ COMMITTED` in the same round trip as the `COMMIT`. The `BEGIN TRANSACTION` goes at the head of the transaction's first statement when that is a batch, costing no round trip; an RPC cannot carry it and is preceded by it. A first statement that does not compile leaves the transaction to begin with the next. A transaction that runs nothing sends nothing. A transaction the server rolls back on its own, under `XACT_ABORT` or in a deadlock, stays rolled back: every later call in it, `Commit` too, returns `ErrTxAborted`, so nothing after the failure runs outside it. `Rollback` is safe to defer, and quiet for a transaction the server already aborted. `BeginFunc` and `BeginTxFunc` run a function in a transaction, committing on nil and rolling back on an error or a panic |
| **Cancellation** | a context's deadline is the socket's, and cancelling the context sends an Attention and closes the connection. `Conn.Cancel`, from any goroutine, stops the running batch with an Attention and keeps the connection: the reply ends with `ErrCanceled`, and a transaction open on it stays open. A context that cannot be cancelled costs nothing |
| **Pooling** | `ResetSession` has the server reset the session, as `sp_reset_connection` does, on the next request's first packet, at no round trip; the reset unprepares the session's statements, so the cache empties to match. `Busy`, `InTransaction` and `IsClosed` say whether a connection can be handed to the next caller. `Config.Copy` for a pool that parses once |
| **Pool** | `NewPool` / `NewPoolConfig`: a pool safe for concurrent use whose `Exec`, `Query`, `QueryRow`, `Begin`, `BeginFunc` and `Ping` hand back the package's own `*Rows`, `*Row` and `*Tx`, so `CollectRows` takes a pool's rows as it takes a connection's. A connection goes back when its rows end or are closed, its row is scanned, or its transaction settles, and has its session reset at no round trip of its own, which rolls back a transaction left open and drops temporary tables. `MaxConns`, `MinConns`, `MaxConnLifetime`, `MaxConnIdleTime`, `HealthCheckPeriod` and `AfterConnect`, named and defaulted as package caduceus's; `pool_max_conns` and the other `pool_*` settings are read from either form of connection string. `Acquire` lends one connection until `Release`; `Stat` reports as pgxpool's did |
| **Tracing** | `Config.Tracer` takes a `QueryTracer`, told when each statement `Exec`, `Query` and `QueryRow` run starts and ends, with the SQL, a copy of its arguments, the rows changed and the error; a query ends when its rows do, and the context a start returns is the one the statement runs in. A transaction's own `COMMIT` and `ROLLBACK` are not traced. Without a tracer it costs nothing |
| **database/sql** | `sql.Open("caduceus-sqlserver", dsn)` or `sql.OpenDB(stdlib.NewConnector(config))`, with `driver.RowsColumnScanner`, so a value is decoded into its destination without a `driver.Value` in between. The session is reset whenever database/sql hands the connection to a new caller. `sql.Conn.Raw` gives the `*mssql.Conn` |
| **Errors** | `*mssql.Error` with the error number, state and severity, and constants for the numbers callers branch on, such as `ErrNumDuplicateKey` and `ErrNumDeadlock`; classify by number, never by message. Its message names the server, procedure and line that raised it, when the server says. `IsRetryable(err)` holds for errors that pass: a deadlock, a lock timeout, a snapshot or memory-optimized conflict, or Azure SQL being busy or failing over. `RetryTx` (or a `Retrier` with its own limits) runs a transaction on a `*Conn` or `*Pool` again after one, with jittered backoff, and returns a `*RetryLimitError` when the retries run out |
| **CDC** | `NewCDCSource` reads change data capture as a `cdc.Source`, polling `cdc.fn_cdc_get_all_changes_<instance>` for every capture instance (or those named) and merging them in commit order: inserts, updates with their old values, deletes, the key from the instance's index columns, and DDL from `cdc.ddl_history`. Each transaction's commit LSN is its `TxID` and, on its last change, the `Position` a new source resumes after. CDC must be on for the database and tables, with SQL Server Agent running the capture job |
| **Bounded** | a value is held to `maxValueSize` (256 MiB), a `(max)` value's chunks included, so a hostile server cannot make the driver allocate without limit; the reply parser and the connection string are fuzzed |

Not yet: Windows and Azure AD logins, named instances through the browser
service, bulk copy, table-valued parameters, MARS, Always Encrypted, and
`varchar` in code pages other than 1252 and UTF-8.

### Performance against go-mssqldb

The same rules: one connection, one caller, `database/sql` held to one
connection. go-mssqldb v1.12 runs twice: as most programs use it, `db.Query`
with arguments, which it sends as `sp_executesql` every time, and through a
statement prepared once with `db.Prepare`. Medians of three 3-second runs
against SQL Server 2022 in a container over loopback TCP, the login encrypted
and the rest not, on the 4-vCPU 2.1 GHz Xeon, Go 1.27.4, the database at
`DELAYED_DURABILITY = FORCED` so that the log's fsync per commit does not drown
the drivers' difference. Each cell is wall time · client CPU · allocations.

| Workload | caduceus | database/sql + caduceus | go-mssqldb | go-mssqldb, prepared |
| :--- | ---: | ---: | ---: | ---: |
| QueryRow by primary key, one argument | **227 µs** · 49.8 µs · 2 | 246 µs · 53.8 µs · 13 | 302 µs · 114 µs · 99 | 297 µs · 112 µs · 99 |
| 10 rows, one argument | **228 µs** · 50.4 µs · 11 | 270 µs · 60.2 µs · 20 | 379 µs · 150 µs · 161 | 376 µs · 151 µs · 161 |
| 1,000 rows, a batch | **813 µs** · 330 µs · 1,001 | 1017 µs · 494 µs · 1,006 | 1485 µs · 1556 µs · 7,799 | 1538 µs · 1603 µs · 7,799 |
| 1,000 rows, one argument | **870 µs** · 342 µs · 1,001 | 1031 µs · 499 µs · 1,010 | 1699 µs · 1778 µs · 7,837 | 1717 µs · 1794 µs · 7,837 |
| UPDATE by primary key, two arguments | **239 µs** · 48.8 µs · 2 | 303 µs · 57.1 µs · 7 | 346 µs · 118 µs · 75 | 356 µs · 120 µs · 75 |
| BEGIN, SELECT, UPDATE, COMMIT | **898 µs** · 194 µs · 6 | 1078 µs · 336 µs · 32 | 1193 µs · 466 µs · 208 | 1266 µs · 505 µs · 219 |

The rows are `SELECT id, name, created, amount`: an `int`, an `nvarchar`, a
`datetime2(6)` and a `float`. Reading 1,000 of them, go-mssqldb spends more
client CPU than the whole query takes caduceus end to end. Through
database/sql, every statement after a reset is prepared afresh with
`sp_prepexec`, still one round trip, so the gap there is the client's work.

```bash
MSSQL_DSN='sqlserver://sa:…@127.0.0.1:1433?database=bench&encrypt=false&TrustServerCertificate=true' \
  go test -run='^$' -bench=MSSQL ./benchmarks
```

## ClickHouse

Package `caduceus/clickhouse` is a ClickHouse driver built the same way: the
native TCP protocol from the protocol up, standard library only, in the same
module, so it adds nothing to `go.mod`. `caduceus/clickhouse/stdlib` is its
`database/sql` driver, registered as `caduceus-clickhouse`.

```go
import "github.com/gsoultan/caduceus/clickhouse"

conn, err := clickhouse.Connect(ctx, "clickhouse://default:secret@db:9000/analytics")
if err != nil {
	return err
}
defer conn.Close(ctx)

var hits uint64
err = conn.QueryRow(ctx, "SELECT count() FROM events WHERE site = ?", "shop").Scan(&hits)

batch, err := conn.PrepareBatch(ctx, "INSERT INTO events (at, site)")
for _, e := range events {
	batch.Append(e.At, e.Site)
}
_, err = batch.Send()
```

| | |
| :--- | :--- |
| **Connect** | clickhouse-go's `clickhouse://user:password@host:9000/database` URL, so a program can switch drivers without rewriting its configuration. `secure=true` for TLS, on port 9440 unless the URL says otherwise, the certificate verified unless `skip_verify=true`; `Config.TLS` takes any `*tls.Config`. Several hosts, `host1:9000,host2:9000`, are tried in turn, with `connection_open_strategy=in_order` (the default), `round_robin` or `random`; a server that answers with an exception ends the search rather than pass it on. `compress=lz4` compresses blocks both ways, LZ4 framed and checksummed with CityHash128 as the server's own are. Any other parameter is a setting sent with every query, such as `max_execution_time=60`, flagged so that the server refuses one it does not know rather than ignore a misspelling |
| **Query** | `Exec`, `Query`, `QueryRow`; arguments bind to `?` placeholders, in order, or with `clickhouse.Named` (`sql.Named` through database/sql) to `{name:Type}` parameters. The server binds them: a `?` becomes a query parameter of the argument's type, its value sent apart from the SQL, so a string is never interpolated. A number or a bool, which carries nothing but itself, goes in place as a literal, which spares the server the substitution; a negative one in parentheses, so that `1-?` cannot become a comment. `WithQueryID` and `WithSettings` put a query ID and settings on one query's context. clickhouse-go interpolates every argument, strings included, into the SQL on the client |
| **Types** | the integers to `Int256` and `UInt256`, `Float32`, `Float64`, `BFloat16`, `Bool`, `Decimal` to 76 digits, `String`, `FixedString`, `Date`, `Date32`, `DateTime` and `DateTime64` with or without a zone, `Time`, `Time64`, `UUID`, `IPv4`, `IPv6`, `Enum8`, `Enum16`, the intervals, and, nested any way, `Nullable`, `LowCardinality`, `Array`, `Map`, `Tuple`, named or not, `Nested`, `SimpleAggregateFunction` and the geo types; and `Variant`, `Dynamic` (with its shared variant, values decoded from their binary type) and `JSON`, read as JSON text, which scans into a string, `[]byte`, a map, a struct or a slice. Arguments and batch values: the Go integers, floats, `bool`, `string`, `[]byte`, `time.Time`, `time.Duration`, `*big.Int`, `netip.Addr`, `[16]byte` for a UUID, slices for arrays, maps, `[]any` or structs for tuples, values of any type for a `Variant` or `Dynamic` column, which the server converts, JSON text, a map or a struct for a `JSON` column, `nil`, any `driver.Valuer`, pointers, and types defined over a basic kind |
| **Results** | a block is read whole, and `Scan` decodes a value at a time from it, into the integers, floats, `string`, `[]byte`, `sql.RawBytes`, `bool`, `time.Time`, `time.Duration`, `*big.Int`, `netip.Addr`, `[16]byte`, a slice, a map or a struct, `any`, the `sql.Null` types, any `sql.Scanner`, or a pointer to any of those for NULL. Reading a row allocates nothing but the strings the caller asks for. The decoders of a result's columns are reused by the next result of the same types. An exception in the middle of the rows is `Err`'s, and leaves the connection usable |
| **Collect** | `CollectRows`, `AppendRows`, `CollectOneRow`, `CollectExactlyOneRow`, `ForEachRow`; rows into scalars (`RowTo`), maps (`RowToMap`) and structs by name or position (`RowToStructByName`, `…ByNameLax`, `…ByPos`, and `RowToAddrOf…` for pointers), matched as package caduceus matches them |
| **Batches** | `PrepareBatch`, `Append`, `Flush`, `Send` and `Abort`: rows encoded column by column, as the server stores them, and sent as blocks. A row that `Append` refuses leaves nothing of itself behind. The encoders, and the buffers they grew, are reused by the next batch into the same columns. `RowsAffected` counts the rows the server inserted |
| **Pool** | `NewPool` / `NewPoolConfig`: a pool safe for concurrent use whose `Exec`, `Query`, `QueryRow`, `PrepareBatch` and `Ping` hand back the package's own `*Rows`, `*Row` and `*Batch`. A connection goes back when its rows end or are closed, its row is scanned, or its batch is sent or aborted, as it is, at no round trip. `MaxConns`, `MinConns`, `MaxConnLifetime`, `MaxConnIdleTime`, `HealthCheckPeriod` and `AfterConnect`, named and defaulted as package caduceus's; `pool_max_conns` and the other `pool_*` parameters are read rather than sent as settings. `Acquire` lends one connection until `Release`; `Stat` reports as pgxpool's did |
| **Tracing** | `Config.Tracer` takes a `QueryTracer`, told when each statement `Exec`, `Query` and `QueryRow` run starts and ends, with the SQL, a copy of its arguments, the rows written and the error; a query ends when its rows do. Without a tracer it costs nothing |
| **Cancellation** | a context's deadline is the socket's, and cancelling the context interrupts the socket; the connection, mid-reply, is then closed. `Rows.Close` on a large result abandoned part way cancels the query, rather than reading it to the end |
| **database/sql** | `sql.Open("caduceus-clickhouse", dsn)` or `sql.OpenDB(stdlib.NewConnector(config))`, with `driver.RowsColumnScanner`, so a value is decoded into its destination without a `driver.Value` in between. ClickHouse has no transactions; as with clickhouse-go, an `INSERT` prepared in one is a batch, a row per `Exec`, which `Commit` sends and `Rollback` abandons. `sql.Conn.Raw` gives the `*clickhouse.Conn` |
| **CDC** | ClickHouse keeps no log of changes, so `NewPollSource` polls a table as a `cdc.Source`: the rows past a cursor, a tuple of columns that grows with every insert such as an insertion time and the key, read in its order with ties kept together. A `ReplacingMergeTree`'s rows are `Replace`s, and rows with `is_deleted = 1` deletes of their key. Each change carries the cursor as its `Position`; `Lag` holds back rows too recent to be sure of. Mutations and lightweight deletes, which change rows in place, are not seen |
| **Errors** | `*clickhouse.Exception` with the code, the nested exceptions, and constants for the codes callers branch on, such as `CodeUnknownTable`; classify by code, never by message |
| **Bounded** | a block is held to `MaxBlockSize` (1 GiB), memory for a block's values grows with the bytes that arrive rather than with the rows it claims, types nest at most 32 deep; the reply parser, the type parser and the connection string are fuzzed |

Not yet: external tables and progress callbacks.

### Performance against clickhouse-go

The same rules: one connection, one caller, `database/sql` held to one
connection, neither driver compressing. clickhouse-go v2.51 runs through its
own API and through database/sql, as caduceus does. Medians of five 3-second
runs against ClickHouse 25.8 in a container over loopback TCP, on the 4-vCPU
2.1 GHz Xeon, Go 1.27.4. Each cell is wall time · client CPU · allocations.

| Workload | caduceus | database/sql + caduceus | clickhouse-go | database/sql + clickhouse-go |
| :--- | ---: | ---: | ---: | ---: |
| QueryRow by key, one argument | **2.75 ms** · 251 µs · 5 | 2.91 ms · 280 µs · 12 | 2.93 ms · 584 µs · 170 | 2.92 ms · 578 µs · 178 |
| 1,000 rows | 2.44 ms · 359 µs · 1,002 | **2.33 ms** · 444 µs · 1,008 | 2.40 ms · 816 µs · 2,164 | 2.66 ms · 1.20 ms · 8,909 |
| 100,000 rows | **14.3 ms** · 10.2 ms · 100,002 | 25.4 ms · 20.2 ms · 100,008 | 20.5 ms · 22.0 ms · 200,193 | 46.5 ms · 46.6 ms · 899,937 |
| Batch of 10,000 rows | **3.35 ms** · 2.28 ms · 39,774 | 6.45 ms · 6.51 ms · 69,792 | 5.04 ms · 5.78 ms · 50,036 | 8.92 ms · 10.2 ms · 90,044 |

The rows are `SELECT id, name, created, amount`: an `Int64`, a `String`, a
`DateTime64(6)` and a `Float64`, read from a MergeTree table of 1,000, or
100,000 of them generated by the server, which leaves it no storage to read
and the drivers all the time. The batch is 10,000 rows of the same columns
into a table of the Null engine, which keeps nothing, so what is measured is
the drivers' encoding and the server's decoding.

Where the drivers' own work shows, a large result or a batch, caduceus takes
30 to 34% less time than clickhouse-go through each one's own API, and 28 to
45% less through database/sql. A query by key, or a thousand rows, is mostly the
server's work, two milliseconds and more of parsing and planning that no
driver can save: there the four are within the noise of one another, from
run to run, and what tells them apart is the client CPU, of which caduceus
spends half, and the allocations: 5 for a row where clickhouse-go makes 170.

```bash
CLICKHOUSE_DSN='clickhouse://default:…@127.0.0.1:9000/default' \
  go test -run='^$' -bench=ClickHouse ./benchmarks
```

## MongoDB

Package `caduceus/mongo` is a MongoDB driver built the same way: from the
protocol up, standard library only, in the same module. `caduceus/mongo/bson`
is its BSON: `D`, `M`, `A`, structs with `bson` tags, every BSON type
including `Decimal128`, `Raw` for reading a document in place, and Extended
JSON.

```go
import (
	"github.com/gsoultan/caduceus/mongo"
	"github.com/gsoultan/caduceus/mongo/bson"
)

client, err := mongo.Connect(ctx, "mongodb://app:secret@db1,db2,db3/?replicaSet=rs0")
if err != nil {
	return err
}
defer client.Disconnect(ctx)

users := client.Database("shop").Collection("users")
res, err := users.InsertOne(ctx, User{Name: "ada"})
err = users.FindOne(ctx, bson.D{{"_id", res.InsertedID}}).Decode(&user)
```

| | |
| :--- | :--- |
| **Connect** | `mongodb://` and `mongodb+srv://` (SRV and TXT records), TLS with `tlsCAFile`, `tlsCertificateKeyFile` and its password, SCRAM-SHA-256 with SASLprep, SCRAM-SHA-1, PLAIN (LDAP) and MONGODB-X509; zlib compression. An option caduceus does not know is refused rather than ignored. MongoDB 4.2 and later |
| **Topology** | standalone, replica set and sharded cluster, followed as the SDAM spec says: a monitor per server, members discovered from the seeds, a stale primary ignored by its election id. Read preferences `primary` … `nearest` with tag sets, `maxStalenessSeconds` and the latency window. A pool per server, cleared on a failover |
| **CRUD** | `InsertOne`, `InsertMany`, `UpdateOne`, `UpdateMany`, `UpdateByID`, `ReplaceOne`, `DeleteOne`, `DeleteMany`, `Find`, `FindOne`, `FindOneAndUpdate`, `FindOneAndReplace`, `FindOneAndDelete`, `CountDocuments`, `EstimatedDocumentCount`, `Distinct`, `Aggregate`, `BulkWrite` (ordered or not), indexes, `RunCommand`. Inserts are sent as OP_MSG document sequences, split to the server's batch and message limits |
| **Sessions** | every operation in a session, implicit or the one `NewSessionContext` carries; causal consistency, snapshot reads, `$clusterTime` gossip |
| **Transactions** | `StartTransaction`, `CommitTransaction`, `AbortTransaction`, and `WithTransaction`, which retries on `TransientTransactionError` and the commit on `UnknownTransactionCommitResult` |
| **Retries** | retryable writes and reads, once, after a network error or a failover |
| **Change streams** | `Watch` on a collection, a database or the deployment, with full documents and pre-images, resuming by itself from its last resume token |
| **CDC** | `Client.NewCDCSource` reads change streams as a `cdc.Source`: each change with its key, before and after, and a `Position` to resume from |

## Cassandra and ScyllaDB

Package `caduceus/cassandra` is an Apache Cassandra and ScyllaDB driver built
the same way: version 4 of the native protocol, standard library only, in the
same module.

```go
import "github.com/gsoultan/caduceus/cassandra"

s, err := cassandra.Connect(ctx, "cassandra://app:secret@10.0.0.1,10.0.0.2/shop?local_dc=dc1")
if err != nil {
	return err
}
defer s.Close()

id := cassandra.RandomUUID()
err = s.Exec(ctx, "INSERT INTO users (id, name) VALUES (?, ?)", id, "Ada")
var name string
err = s.QueryRow(ctx, "SELECT name FROM users WHERE id = ?", id).Scan(&name)
```

| | |
| :--- | :--- |
| **Cluster** | the nodes found in `system.peers` and followed through the topology, status and schema events the server pushes; up to 32,768 requests multiplexed over each connection; `local_dc` for a data center aware choice of node; token-aware routing from a statement's first run, the partition key it binds hashed with Murmur3 and its replicas placed by the keyspace's own replication, `SimpleStrategy` or `NetworkTopologyStrategy` with its racks, as Cassandra places them; reads, and writes marked idempotent, fall over to the next node. `compression=lz4` compresses frames both ways |
| **ScyllaDB** | shard awareness: a connection to each of a node's shards, one per CPU, dialled through the shard-aware port when it answers, and each request sent on the shard that owns its partition, so that no request hops between shards. Tablets: where a table's tablets live is learnt from the hint ScyllaDB returns with a request that missed, and later requests go straight to the replica and shard. Lightweight transactions, which ScyllaDB marks, go to their replicas in the same order every time, so that they do not contend over Paxos. `shard_aware=false` turns shards off |
| **Query** | `Exec`, `Query`, `QueryRow`, `ExecBatch` (logged, unlogged, counter); a statement with arguments is prepared once per connection and executed by its id, prepared again when a node forgets it; paging as `Next` reaches the end of each page; consistency, serial consistency and timestamps per statement; `WithTracing` traces one, and `Session.Trace` reads the trace, its events and the shard or thread of each |
| **Types** | every CQL type: collections, user-defined types, tuples, `duration`, `varint`, `decimal`, and Cassandra 5.0's `vector` |
| **CDC** | `NewCommitLogSource` reads Apache Cassandra's change data capture as a `cdc.Source`: the commit log segments a node with `cdc_enabled` links into `cdc_raw`, read up to what the index file says is synced, every write to a table `WITH cdc = true`: inserts, updates with the columns set and set to null, collection elements added or the whole collection replaced, row, range and partition deletions. Commit log versions 6 to 8 (Cassandra 3.0 to 5.0), uncompressed or LZ4, Snappy or Deflate. It runs beside the node, one source per node; each change carries a position to resume from, and `Ack` with `Delete` removes the segments read, so that `cdc_raw` does not fill. `NewScyllaCDCSource` reads ScyllaDB's CDC log tables, with pre- and post-images when the table has them, following the CDC generations and their streams |

CI tests against Cassandra 4.1 and 5.0 and ScyllaDB 6.2 on two shards, each with and without compression.

## CockroachDB

CockroachDB speaks PostgreSQL's protocol, so `caduceus` itself is its driver:
queries, every CockroachDB type that PostgreSQL has (and `ENUM`s, `INET`,
arrays, `JSONB`, `INTERVAL`), `COPY FROM`, batches, pipelines, prepared
statements, savepoints, the pool and `database/sql` are tested live against
it. Package `caduceus/cockroach` adds what CockroachDB has of its own.

```go
import "github.com/gsoultan/caduceus/cockroach"

pool, err := cockroach.NewPool(ctx, "postgres://app@crdb:26257/bank?sslmode=verify-full")
if err != nil {
	return err
}
defer pool.Close()

// Run again, inside the same transaction, on every retryable error.
err = cockroach.ExecuteTx(ctx, pool, caduceus.TxOptions{}, func(tx *caduceus.Tx) error {
	var balance int64
	if err := tx.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = $1", from).Scan(&balance); err != nil {
		return err
	}
	if balance < amount {
		return errInsufficientFunds // returned as it is, once
	}
	_, err := tx.Exec(ctx, "UPDATE accounts SET balance = balance + $1 WHERE id = $2", -amount, from)
	return err
})
```

- **Connections.** `Connect`, `NewPool`, `ParseConfig`, `ParsePoolConfig`
  and `OpenDB` (on this module's `database/sql` driver) ask for protocol 3.0
  at once. CockroachDB does not speak 3.2, which a connection asks for first
  by default, so a plain `caduceus.Connect` works but dials every connection
  twice. Several hosts, `load_balance_hosts=random`, `sslmode=verify-full`
  and `options=--cluster=name` all work as in `caduceus`.
- **Transaction retries.** `ExecuteTx` (on a `Conn` or a `Pool`) and
  `ExecuteSQLTx` (on any `*sql.DB`) run the function inside the savepoint
  `cockroach_restart`, roll back to it and run the function again on SQLSTATE
  40001, and commit with `RELEASE SAVEPOINT`. A retry keeps the priority the
  transaction gained, and after the first one each waits a little, with
  jitter, so transactions that keep meeting spread out. A `Retrier` sets
  `MaxRetries` (50 by default); past it the last error comes back in a
  `*RetryLimitError`. A commit whose outcome is unknown, SQLSTATE 40003 or a
  connection lost while it waits, is an `*AmbiguousCommitError`.
  `IsRetryable` tells a retryable error.
- **Reads of the past.** `ReadAsOf` and `ReadSQLAsOf` run a read-only
  transaction `AS OF SYSTEM TIME` `At(t)`, `Ago(d)` or `FollowerRead()`, the
  last served by the nearest replica. `MaxStaleness(d).Clause()` is a bounded
  staleness read for one statement.
- **Change data capture.** `NewChangefeedSource` runs a sinkless changefeed
  (`CREATE CHANGEFEED FOR` with no `INTO`) on a connection of its own and
  reads it as a `cdc.Source`. It asks for before images, commit timestamps
  and resolved timestamps, holds changes until a resolved timestamp covers
  them, and hands them on in commit order: inserts, updates with `Before` and
  `After`, deletes with `Before`, the key from the primary key, and the
  changes of one transaction under one `TxID`. Each resolved timestamp is the
  `Position` of the last change it covers, so a source resumed from it reads
  each change once. Tables of several column families are watched too, their
  families put back together into one change per row. Values keep their JSON
  form, with numbers as `json.Number` so that a `DECIMAL` or an `INT8` keeps
  its digits. `InitialScan` emits the tables' rows first; `Cursor` starts at a
  past time. A broken feed is started again from the last resolved
  timestamp. Rangefeeds must be on (`kv.rangefeed.enabled`).

What CockroachDB does not have, `caduceus` cannot give it: `LISTEN`/`NOTIFY`,
large objects, range types, geometric types, `COPY TO` in binary, and
`DEFERRABLE` transactions. CI tests against CockroachDB 24.3 and 25.2.

## Oracle

Package `caduceus/oracle` is an Oracle Database driver built the same way: the
TNS and TTC protocols from the wire up, standard library only, in the same
module. There is no Oracle client, no Instant Client and no cgo.
`caduceus/oracle/stdlib` is its `database/sql` driver.

```go
import "github.com/gsoultan/caduceus/oracle"

conn, err := oracle.Connect(ctx, "oracle://app:secret@db:1521/ORCLPDB1")
if err != nil {
	return err
}
defer conn.Close(ctx)

var name string
err = conn.QueryRow(ctx, "SELECT name FROM users WHERE id = :1", 42).Scan(&name)
```

| | |
| :--- | :--- |
| **Connect** | `oracle://user:password@host:1521/service`, or `?sid=` for a SID; `role=sysdba` or `sysoper`; `tls=true` (or `insecure`) with `tls_server_name`, and `Config.TLS` for any `*tls.Config`; `connect_timeout`, `prefetch_rows`, `program`. Listener redirects are followed. Native network encryption is negotiated off. The O5LOGON login with the 11g (6949) and 12c (18453, PBKDF2-SHA512) verifiers; the password never crosses the network |
| **Query** | `Exec`, `Query`, `QueryRow`; arguments are `:1`, `:2` or `:name`, bound by the server and never interpolated, or `oracle.NamedArg` (`sql.Named` through database/sql). Rows are prefetched, 256 at a time by default, the first batch in the same round trip as the execute. Cursors are closed at the head of the next call, at no round trip of their own |
| **Types** | `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR`, `LONG`; `NUMBER` as `int64` when it fits and as `oracle.Number`, its exact decimal text, when it does not; `BINARY_FLOAT`, `BINARY_DOUBLE`; `DATE`, `TIMESTAMP`, `WITH TIME ZONE` (its offset kept) and `WITH LOCAL TIME ZONE`; `INTERVAL DAY TO SECOND` as `time.Duration` and `YEAR TO MONTH` as `oracle.IntervalYM`; `RAW`, `LONG RAW`; `CLOB`, `NCLOB` and `BLOB` read in full in the same fetch and bound from a string or `[]byte` of any size; `ROWID`, `UROWID`; 23ai `BOOLEAN`. Character sets AL32UTF8, UTF8, AL16UTF16, US7ASCII, WE8ISO8859P1 and WE8MSWIN1252 |
| **PL/SQL** | anonymous blocks and procedure calls, with `oracle.Out` (`sql.Out` through database/sql) for OUT and IN OUT arguments |
| **Transactions** | `Begin`, `BeginTx` with `READ COMMITTED`, `SERIALIZABLE` or read only; `BeginFunc` commits on nil and rolls back on an error or a panic. Outside a transaction each statement commits |
| **Cancellation** | a context that ends during a call closes the connection, since TTC has no cancel the driver can rely on; the call returns the context's error |
| **Errors** | `*oracle.Error` with the ORA- code, message and the position in the statement; `oracle.IsCode(err, oracle.CodeUniqueViolation)` and the other constants |
| **database/sql** | `sql.Open("caduceus-oracle", dsn)` or `sql.OpenDB(stdlib.NewConnector(config))`, with column types, precision and scale. `sql.Conn.Raw` gives the `*oracle.Conn` |
| **CDC** | `NewLogMinerSource` reads committed changes through LogMiner as a `cdc.Source`: inserts, updates with their old values, deletes, the key from the primary key, `TRUNCATE` and DDL. Only committed transactions are emitted, in commit order, with rolled-back statements and savepoints left out. Large values written in the same statement are folded into it. A CDB root or non-CDB adds the online and archived logs itself; in a PDB, `LogMinerOptions.PDB` mines it in place. Each change's `Position` is a restart SCN and a commit SCN, so a new source resumes from the last one it acknowledged without repeating or losing a transaction. Needs supplemental logging and `LOGMINING`; archive log mode to resume across log switches |

CI tests against Oracle 23ai Free. The protocol is the one 12.2 and later
speak, so 19c and 21c should work as well.

## ArangoDB

Package `caduceus/arangodb` is a client for ArangoDB's HTTP API, standard
library only, in the same module.

```go
import "github.com/gsoultan/caduceus/arangodb"

client, err := arangodb.Connect(ctx, "arangodb://root:secret@localhost:8529/shop")
if err != nil {
	return err
}
defer client.Close()

names, err := arangodb.All[string](ctx, client,
	"FOR u IN users FILTER u.age >= @min RETURN u.name", map[string]any{"min": 21})
```

| | |
| :--- | :--- |
| **Connect** | `arangodb://user:password@host:8529/database`, `arangodbs://` for HTTPS, with basic authentication; `Use` reaches another database over the same connections. The password never follows a redirect to another host |
| **AQL** | `Query` and `QueryWith` with bind parameters (`@value`, `@@collection`); a `Cursor` fetches a batch at a time (`batch_size`), and `Close` frees one left unread on the server, even after its context is done. Options for counts, full counts, streaming cursors, a server-side time limit and a memory limit. `All[T]` decodes every result |
| **Documents** | `CreateDocument`, `ReadDocument`, `UpdateDocument`, `ReplaceDocument` and `RemoveDocument`, with `If-Match` revisions, `waitForSync` and the written document returned |
| **Schema** | Collections (document and edge), databases, and named graphs with their edge definitions |
| **Errors** | `*arangodb.Error` with the HTTP status, ArangoDB's error number and its message; `IsNotFound`, `IsConflict` and `IsPreconditionFailed`. Responses are bounded at 64 MiB |

CI tests against ArangoDB 3.11 and 3.12.

## Gremlin: JanusGraph, Gremlin Server and Neptune

Package `caduceus/gremlin` is a client for Gremlin servers, written on the
standard library alone, with its own WebSocket client and GraphSON 3.0
codec. It is in the same module.

```go
import "github.com/gsoultan/caduceus/gremlin"

client, err := gremlin.Open(ctx, "gremlin://localhost:8182/gremlin")
if err != nil {
	return err
}
defer client.Close()

results, err := client.Submit(ctx,
	"g.V().hasLabel('person').has('age', gt(min)).values('name')",
	map[string]any{"min": 30})
```

| | |
| :--- | :--- |
| **Connect** | `gremlin://user:password@host:8182/gremlin`, `gremlins://` (or `wss://`) for TLS. The server's SASL PLAIN challenge is answered from the user and password. `Config.Sign` signs the WebSocket upgrade, for Amazon Neptune's IAM authentication, and `Config.Header` adds headers to it |
| **Requests** | Scripts with bindings, which are sent typed: the integer and float types, `bool`, `string`, `time.Time`, `[]byte`, `*big.Int`, and slices and maps of those. `Submit` collects the results, up to 256 MiB; `Stream` calls a function for each as the server's batches arrive. `traversal_source` aliases `g`, and `evaluation_timeout` bounds scripts on the server |
| **Results** | `Vertex`, `Edge`, `VertexProperty`, `Property`, `Path`; `int32`, `int64`, `float32`, `float64` as the server types them; `*big.Int`, `json.Number` for big decimals; `time.Time`; `[]any`; and `map[any]any`, with `T` tokens such as `id` as keys. JanusGraph's edge ids are `RelationID`, and go back as bindings. Bulk sets are expanded, up to a million items |
| **Connections** | A pool of WebSocket connections, one request at a time on each. The WebSocket client masks its frames, answers pings, reassembles fragments and checks every limit. Cancelling a context closes the connection, since Gremlin cannot cancel a script |
| **Errors** | `*gremlin.Error` with the status code (597 for a failed script, 598 for a timeout, 401 for a refused login), the message and the exception classes. Messages are bounded at 64 MiB, and the frame reader, the GraphSON decoder and the connection string parser are fuzzed |

CI tests against JanusGraph 1.1 and Gremlin Server 3.7, with TLS and a
login.

## Hive and Spark SQL

Package `caduceus/hive` is a client for HiveServer2 and the Spark Thrift
Server, which share the TCLIService protocol, written on the standard
library alone, with its own Thrift codec. It is in the same module.

```go
import "github.com/gsoultan/caduceus/hive"

client, err := hive.Open(ctx, "hive://user:password@localhost:10000/default")
if err != nil {
	return err
}
defer client.Close()

rows, err := client.Query(ctx, "SELECT name, total FROM sales WHERE day = ?", day)
if err != nil {
	return err
}
defer rows.Close()
for rows.Next() {
	var name string
	var total int64
	if err := rows.Scan(&name, &total); err != nil {
		return err
	}
}
return rows.Err()
```

| | |
| :--- | :--- |
| **Connect** | `hive://user:password@host:10000/database`, `hives://` for TLS. The binary transport logs in with SASL PLAIN (the servers' NONE, LDAP and CUSTOM modes) or `auth=NOSASL`; `transport=http` goes over HTTP with basic authentication, to `http_path`. Any other option is a hiveconf setting for the session. Kerberos is not supported |
| **Sessions** | A pool of sessions, one per connection; `WithConn` for statements that depend on each other, such as `SET` then a query |
| **Statements** | Run asynchronously and polled; cancelling the context cancels the statement on the server. Results come in batches by column (`fetch_size`, 10,000 rows by default). `?` placeholders become SQL literals on the client, since the servers take no parameters: strings with backslash escapes, `[]byte` as `unhex`, `time.Time` as a `TIMESTAMP` literal |
| **Types** | `BOOLEAN` as `bool`, the integers as `int64`, `FLOAT` and `DOUBLE` as `float64`, `TIMESTAMP` and `DATE` as `time.Time`, `BINARY` as `[]byte`, and `STRING`, `VARCHAR`, `CHAR`, `DECIMAL`, the intervals and the complex types (as the server's JSON text) as `string` |
| **Catalog** | `Schemas`, `Tables` and `TableColumns`, as JDBC's metadata calls have them; `Version` |
| **Errors** | `*hive.Error` with the SQL state, the server's error code and its message; `*hive.AuthError` for a refused login. Replies are bounded at 256 MiB, and the Thrift decoder and the placeholder binder are fuzzed |

CI tests against Hive 4.0.1 and Spark 3.5.3, over the binary and HTTP
transports.

## NebulaGraph

Package `caduceus/nebula` is a client for NebulaGraph's graph service,
standard library only, over the Thrift codec the Hive client uses. It is
in the same module.

```go
import "github.com/gsoultan/caduceus/nebula"

client, err := nebula.Open(ctx, "nebula://root:nebula@graphd1:9669,graphd2:9669/social")
if err != nil {
	return err
}
defer client.Close()

rs, err := client.Execute(ctx,
	"MATCH (p:person) WHERE p.person.age > $min RETURN p.person.name AS name",
	map[string]any{"min": 30})
```

| | |
| :--- | :--- |
| **Connect** | `nebula://user:password@host:9669/space`, `nebulas://` for TLS; several graphd hosts are taken in turn, moving on from one that does not answer |
| **Sessions** | A pool of sessions, each started in the space; a statement that leaves the space takes its session out of the pool, and `WithConn` keeps one session for statements that depend on each other. A session the server dropped is replaced and the statement, which never ran, sent again once |
| **Statements** | nGQL and openCypher with `$name` parameters, sent typed: integers, floats, `bool`, strings, `time.Time`, `Date`, `Time`, `Duration`, and lists and maps of those |
| **Values** | `Vertex` with its tags, `Edge`, `Path`, `Date`, `Time`, `time.Time` for DATETIME, `Duration`, `Geography`, `[]any`, `map[string]any`, nested data sets, and `Null` for NULLs with a reason such as NaN or BAD_TYPE |
| **Errors** | `*nebula.Error` with the server's code (`CodeSyntaxError`, `CodeSemanticError`, `CodeBadUsernamePassword`...) and message. Partial successes are flagged on the result. Replies are bounded at 256 MiB, and the reply decoder is fuzzed |

CI tests against NebulaGraph 3.8 with authorization on.

## Druid

Package `caduceus/druid` is a client for Apache Druid over its HTTP API,
standard library only, in the same module.

```go
import "github.com/gsoultan/caduceus/druid"

client, err := druid.Connect(ctx, "druid://localhost:8888?sqlTimeZone=UTC")
if err != nil {
	return err
}
defer client.Close()

rows, err := client.Query(ctx, `SELECT channel, COUNT(*) FROM wikipedia
	WHERE __time >= ? GROUP BY 1 ORDER BY 2 DESC LIMIT 5`, since)
if err != nil {
	return err
}
defer rows.Close()
for rows.Next() {
	var channel string
	var n int64
	if err := rows.Scan(&channel, &n); err != nil {
		return err
	}
}
return rows.Err()
```

| | |
| :--- | :--- |
| **Connect** | `druid://user:password@router:8888`, `druids://` for HTTPS, with basic authentication; every other option is a query context entry, such as `sqlTimeZone`, `timeout` or `useCache`. The password never follows a redirect to another host |
| **SQL** | `Query` streams rows a line at a time and checks Druid's closing blank line, so results cut short are `ErrTruncated`, not fewer rows; `?` parameters typed as VARCHAR, BIGINT, DOUBLE, BOOLEAN, TIMESTAMP and ARRAY; each query gets an id, and closing its rows early or cancelling its context cancels it on Druid; `Cancel` by id |
| **Types** | Columns carry their name, Druid type and SQL type; `TIMESTAMP` and `DATE` come back as `time.Time`, the integers as `int64`, `DOUBLE` and `FLOAT` as `float64` (NaN and infinities too), `BOOLEAN` as `bool`, arrays as `[]any`, complex types as decoded JSON |
| **Allocations** | Each value is decoded straight into its type and boxed into an `any` only for `Values`: `Scan` into `*int64`, `*float64`, `*bool`, `*string`, `*time.Time` or their `sql.Null` types allocates only the strings it copies out, and nothing at all with `*sql.RawBytes` for text |
| **Ingestion and more** | `SubmitSQLTask` for SQL-based ingestion (INSERT and REPLACE on the multi-stage engine), `TaskStatus` and `WaitTask`; `Native` for native JSON queries; `Datasources`, `DropDatasource`, `Ping`, `Version` |
| **Errors** | `*druid.Error` with the HTTP status and Druid's error code, category and message, from Druid 28's error format or the one before. Rows are bounded at 16 MiB and other responses at 64 MiB (fuzzed) |

CI tests against Druid 31 on a single machine.

## Redis

Package `caduceus/redis` is a client for Redis and Redis Stack over RESP3, or
RESP2 for servers before Redis 6, standard library only, in the same module:
commands of every kind, auto-pipelined connections shared by every goroutine,
a connection pool, pub/sub, change data capture from streams and keyspace
notifications, and Redis Stack's vector search.

```go
import "github.com/gsoultan/caduceus/redis"

client, err := redis.Open(ctx, "redis://default:secret@localhost:6379/0")
if err != nil {
	return err
}
defer client.Close()

err = client.CreateIndex(ctx, redis.IndexDef{
	Name: "docs", Prefixes: []string{"doc:"},
	Schema: []redis.SchemaField{
		{Name: "title", Type: "TEXT"},
		{Name: "embedding", Type: "VECTOR", Vector: &redis.VectorField{Dim: 384, Distance: "COSINE"}},
	},
})
_, err = client.HSet(ctx, "doc:1", "title", "Go", "embedding", redis.VectorBytes(embedding))
hits, err := client.KNN(ctx, redis.KNN{
	Index: "docs", Field: "embedding", Vector: query, K: 5, Return: []string{"title"},
})
```

| | |
| :--- | :--- |
| **Connect** | `redis://user:password@host:6379/db`, `rediss://` for TLS, `unix:///path.sock`; `protocol` (3 by default, 2), `multiplex`, `client_name`, `connect_timeout`, `tls=insecure`, and the `pool_*` options. `HELLO 3` logs in, falling back to `AUTH` on servers without it |
| **Shared connections** | Commands from many goroutines share `multiplex` connections (2 by default; -1 turns sharing off): each caller's command is appended to a buffer, one write sends what has gathered, and replies are handed back in order, so a burst of callers costs a system call each way per batch, for the client and for the server. A caller with no other in flight takes a pooled connection instead, which skips the hand-offs. Commands that block or change the connection (`BLPOP`, `XREAD`, `MULTI`, `WATCH`, `SUBSCRIBE`, `SELECT`, `CLIENT` …) always take a connection of their own. At most 4096 calls wait on one connection, so callers faster than the server wait rather than pile up memory on either side; a command given up on before it was written is taken out and never sent; and a connection that answers nothing for 2 seconds after its oldest caller gave up is closed and replaced |
| **Commands** | `Do` any command and `Pipeline` many in one round trip; `Batch` encodes commands as they are added, `Strings` without boxing, for `Exec` to send: a batch reused after `Reset` allocates once per round trip. Every RESP3 type: maps, sets, doubles (with infinities and NaN), booleans, big numbers, verbatim strings, attributes; push messages are set aside. Helpers `Get`, `Set`, `SetString` (no allocation), `MGet`, `Del`, `Exists`, `Expire`, `HSet`, `HGetAll`, which read their replies straight into strings, slices and maps, the strings of an `MGet` or `HGetAll` sharing a few allocations rather than one each, and `String`, `Int`, `StringMap` to read replies. `WithConn` for `MULTI` and `WATCH` |
| **Large values** | A string argument of 64 KiB or more, given to `Do`, `Set`, `Pipeline` or `Batch.Do`, is not copied: its first 16 KiB go out with the command's header, and the rest straight from the caller's string. A reply's bulk string larger than the 64 KiB read buffer is read from the socket straight into memory of its own, allocated once for its announced length up to 16 MiB and grown beyond as data arrives, and becomes the string without a copy. A 1 MiB `GET` allocates the value and nothing else |
| **Client-side caching** | `cache_size` (bytes) turns it on: `GetCached` serves a value it has read before from the client's memory, with no round trip and no allocation, until Redis says the key changed, expired or was evicted (`CLIENT TRACKING ON OPTIN` on the shared connections, invalidations read in order with the replies), its own time to live or `cache_ttl` (a minute by default) passes, or room is needed. A value is cached only if no invalidation arrived between its `GET` and the `PTTL` after it, and losing a connection drops the whole cache. Reads take no lock. Needs RESP3 and shared connections; without them `GetCached` is `Get` |
| **Pub/sub** | `Subscribe` and `PSubscribe` open a `PubSub` on a connection of its own; `Receive` returns each `Message`, and a context that ends before a message starts to arrive leaves the `PubSub` usable |
| **CDC** | `NewStreamSource` reads streams as a `cdc.Source`: each entry an insert with its fields and ID, and a `Position` that resumes exactly after it. With a consumer group (created if asked) the source is a `cdc.Acker`: entries delivered before and never acknowledged come first, and `Ack` acknowledges with `XACK`. `NewKeyspaceSource` follows keyspace notifications: the key and event of every change, deletes, inserts and updates told apart; the server keeps none, so they carry no `Position` |
| **Vector search** | `CreateIndex` on hashes or JSON with TEXT, TAG, NUMERIC, GEO and HNSW or FLAT VECTOR fields; `KNN` with a prefilter and `EF_RUNTIME`; `Search` with return fields, sorting, paging and parameters, in RESP2's or RESP3's reply form; `DropIndex`, `Indexes`; `VectorBytes` and `BytesVector` |
| **Contexts** | A deadline or cancellation interrupts the socket; the connection, which may be mid-reply, is closed and the pool opens another |
| **Errors** | `*redis.Error` with its kind (`ERR`, `WRONGTYPE`, `WRONGPASS`) and message, in place in a pipeline's replies; `ErrNil`. Replies are bounded: bulk strings at 512 MiB, 16 Mi elements and 64 levels (fuzzed). The password never appears in an error |

CI tests against Redis Stack 7.4, Redis 7.4 and Redis 5, which speaks only
RESP2.

## Pebble

Package `caduceus/pebble` opens a [Pebble](https://github.com/cockroachdb/pebble)
store, the embedded key-value engine under CockroachDB, behind a connection
string and a context-first API like the network drivers'. Pebble is a
dependency, so the package is a module of its own: only a program that imports
it downloads Pebble, and caduceus itself still requires nothing.

```go
import "github.com/gsoultan/caduceus/pebble"

db, err := pebble.Open(ctx, "pebble:///var/lib/app/kv?cache_size=256MiB")
if err != nil {
	return err
}
defer db.Close()

err = db.Set(ctx, []byte("user:1"), []byte("ada"))
buf, err = db.AppendGet(ctx, buf[:0], []byte("user:1")) // no allocation of its own
err = db.Scan(ctx, pebble.Range{Prefix: []byte("user:")}, func(k, v []byte) error {
	return nil // k and v are valid until fn returns
})
err = db.Write(ctx, func(b *pebble.Batch) error { // atomic: all or none
	b.Set([]byte("user:2"), []byte("grace"))
	return b.Delete([]byte("user:1"))
})
```

| | |
| :--- | :--- |
| **Open** | `pebble:///abs/dir`, `pebble://rel/dir` or `pebble:rel/dir`, `pebble://?memory=true`; `sync` (true by default; false acknowledges a write before it reaches the disk), `read_only`, `must_exist`, `disable_wal`, `cache_size` and `memtable_size` (with `KiB`, `MiB`, `GiB` …), `max_open_files`, `l0_compaction_threshold`, `bloom_bits`, `compression` (`none`, `fastest`, `balanced`, `good`). `Config.Options` sets anything else on Pebble's own `Options` |
| **Reads** | `Get` (a copy), `AppendGet` into the caller's buffer, `GetFunc` with the value in place, `Has`; `Scan` over a `Range` (bounds, prefix, reverse, limit) with a callback, `ErrStop` to end it; `NewIterator` with `Next`, `Seek`, `Key`, `Value`; `NewSnapshot` for reads of one moment, with the same methods |
| **Writes** | `Set`, `Delete`, `DeleteRange`; `NewBatch` and `Write` for atomic batches, whose buffer is reused from one `Commit` to the next; `Flush`, `Compact`, `Checkpoint` (an online backup, hard-linked), `Metrics` |
| **Defaults** | A 64 MiB block cache: Pebble's 8 MiB is less than its memtables reserve from it, so nothing is cached and every read decompresses its blocks again. A 10-bit Bloom filter on every table, zstd on the two lowest levels where most data lives, and the newest table format for a new store (an existing one is not moved). On 200,000 keys across several tables, a read is 6.5 times as fast as on Pebble's defaults (2.3 µs against 15 µs) |
| **Safety** | What Pebble panics on is an error here: a call after `Close` is `ErrClosed`, a batch past Pebble's 4 GiB limit `ErrTooLarge`, an iterator or batch used after its `Close` does nothing. `Close` waits for the calls in flight, and refuses with `ErrOpenHandles` while an iterator, snapshot or batch is open, since Pebble cannot close under them. A panic in a `Scan`, `GetFunc` or `Write` callback releases what it held. Pebble's disk-health goroutine, which Pebble leaks when `Open` fails, is stopped |
| **Allocation** | `AppendGet`, `GetFunc`, `Has`, `Set`, `Delete`, forward `Scan`s and a batch's writes and `Commit` allocate nothing of their own (tested). A read that reaches a table costs 16 bytes inside Pebble, as Pebble's own `Get` does. Each call costs a read lock and a context check over calling Pebble directly; the benchmarks run every operation both ways |
| **Pebble v1 stores** | Pebble v2 opens no store older than format 13, and Pebble v1 made every store at format 1 unless told otherwise. `NewDB` refuses such a store with `ErrFormatTooOld` before Pebble does, and never writes to it. The module `caduceus/pebble/upgrade`, which links Pebble v1 and so is a module of its own, moves it forward in place: `upgrade.Upgrade(ctx, dir)` ratchets it to Pebble v1's newest format, which v2 reads, without copying the keys, and does nothing to a store that needs nothing |

## Qdrant

Package `caduceus/qdrant` is a client for the Qdrant vector database over its
gRPC API, standard library only, in the same module: gRPC goes over
`net/http`'s HTTP/2 (`internal/grpcx`), in plain text with prior knowledge or
over TLS, and protobuf is written and read field by field
(`internal/protowire`), without generated code.

```go
import "github.com/gsoultan/caduceus/qdrant"

client, err := qdrant.Connect(ctx, "qdrant://127.0.0.1:6334?api_key=secret")
if err != nil {
	return err
}
defer client.Close()

err = client.CreateCollection(ctx, qdrant.CollectionConfig{
	Name:    "docs",
	Vectors: &qdrant.VectorParams{Size: 384, Distance: qdrant.Cosine},
})
err = client.Upsert(ctx, "docs", []qdrant.Point{
	{ID: qdrant.NumID(1), Vector: embedding, Payload: map[string]any{"lang": "en"}},
}, true)
hits, err := client.Search(ctx, "docs", qdrant.Search{
	Vector: query, Limit: 5, WithPayload: true,
	Filter: &qdrant.Filter{Must: []qdrant.Condition{qdrant.Match("lang", "en")}},
})
```

| | |
| :--- | :--- |
| **Connect** | `qdrant://host:6334` (the gRPC port), `qdrants://` for TLS; `api_key` (or as the user part), `tls=true` or `insecure`, `timeout`. A context's deadline is sent as `grpc-timeout` |
| **Collections** | `CreateCollection` with one vector, named vectors and sparse vectors, any distance, shards and replicas; `DeleteCollection`, `CollectionExists`, `ListCollections`, `Collection` (status and counts); `CreateFieldIndex` for keyword, integer, float, geo, text, bool, datetime and UUID payload indexes |
| **Points** | numeric and UUID ids; dense, named and sparse vectors; payloads of any JSON-like Go value, read back as `int64`, `float64`, `string`, `bool`, `[]any` and `map[string]any`. `Upsert`, `Get`, `Delete`, `DeleteWhere`, `SetPayload`, `Scroll` by page, `Count` |
| **Search** | `Search` near a vector, by name for named vectors, with a filter, a score threshold, offset, HNSW `ef` or exact search, payloads and vectors |
| **Filters** | `Must`, `Should`, `MustNot` of `Match` (keyword, integer, bool), `MatchAny`, `MatchExcept`, `MatchText`, `Range`, `HasID`, `IsEmpty`, `IsNull`, `Nested` and `Sub` |
| **Errors** | `*qdrant.Error` with the gRPC status code and message; `IsNotFound`. A response past 64 MiB is refused. The API key never appears in an error |

CI tests against Qdrant 1.13 and the latest release.

## Milvus

Package `caduceus/milvus` is a client for the Milvus vector database over its
gRPC API, standard library only, in the same module: it shares the
`internal/grpcx` and `internal/protowire` packages with Qdrant, so protobuf is
written and read field by field without generated code.

```go
import "github.com/gsoultan/caduceus/milvus"

client, err := milvus.Connect(ctx, "milvus://root:Milvus@127.0.0.1:19530")
if err != nil {
	return err
}
defer client.Close()

err = client.CreateCollection(ctx, milvus.Schema{
	Name: "docs",
	Fields: []milvus.Field{
		{Name: "id", Type: milvus.Int64, PrimaryKey: true},
		{Name: "title", Type: milvus.VarChar, MaxLength: 200},
		{Name: "embedding", Type: milvus.FloatVector, Dim: 384},
	},
}, nil)
err = client.CreateIndex(ctx, "docs", "embedding", milvus.Index{Type: "HNSW", Metric: "COSINE"})
err = client.LoadCollection(ctx, "docs")
_, err = client.Insert(ctx, "docs", "",
	milvus.Int64Column("id", ids),
	milvus.VarCharColumn("title", titles),
	milvus.FloatVectorColumn("embedding", embeddings))
hits, err := client.Search(ctx, "docs", milvus.Search{
	Vectors: [][]float32{query}, Limit: 5, OutputFields: []string{"title"},
	Filter: `title like "Go%"`,
})
```

| | |
| :--- | :--- |
| **Connect** | `milvus://user:password@host:19530/database`, `milvuss://` for TLS; `token` (an API key, or `user:password`), `tls=true` or `insecure`, `timeout`. A context's deadline is sent as `grpc-timeout` |
| **Collections** | `CreateCollection` from a `Schema` (primary keys, AutoID, VarChar lengths, arrays, partition keys, dynamic fields), `DescribeCollection`, `HasCollection`, `ListCollections`, `DropCollection`; partitions and databases |
| **Indexes and loading** | `CreateIndex` with any index type, metric and parameters, `DescribeIndexes`, `DropIndex`; `LoadCollection` waits until the collection is loaded; `ReleaseCollection`, `LoadState`, `Flush` |
| **Data** | `Insert`, `Upsert` and `Delete` by expression, column by column: Bool, the integers, Float, Double, VarChar, JSON, Array, dense float, binary, float16 and bfloat16 vectors, sparse vectors, and dynamic fields in `$meta` |
| **Search and query** | `Search` with dense or sparse vectors, a filter expression, limit and offset, index parameters, group by, partitions and consistency level; `Query` by expression with output fields, read back as a `ResultSet` of columns or rows |
| **Errors** | `*milvus.Error` with Milvus's code and reason; `IsNotFound`. A response past 64 MiB is refused. The password never appears in an error |

CI tests against Milvus 2.4 and 2.5 standalone, with authentication on.

## Weaviate

Package `caduceus/weaviate` is a client for the Weaviate vector database over
its REST and GraphQL API, standard library only, in the same module.

```go
import "github.com/gsoultan/caduceus/weaviate"

client, err := weaviate.Connect(ctx, "weaviate://api-key@localhost:8080")
if err != nil {
	return err
}
defer client.Close()

err = client.CreateClass(ctx, weaviate.Class{
	Class:      "Article",
	Vectorizer: "none",
	Properties: []weaviate.Property{{Name: "title", DataType: []string{"text"}}},
})
_, err = client.BatchCreate(ctx, []weaviate.Object{
	{Class: "Article", Properties: map[string]any{"title": "Go"}, Vector: embedding},
})
hits, err := client.Search(ctx, weaviate.GetRequest{
	Class: "Article", Properties: []string{"title"}, Additional: []string{"distance"},
	NearVector: &weaviate.NearVector{Vector: query}, Limit: 5,
	Where: weaviate.Like("title", "G*"),
})
```

| | |
| :--- | :--- |
| **Connect** | `weaviate://api-key@host:8080`, `weaviates://` for HTTPS; `api_key`, `tls=true` or `insecure`, `timeout`. `Config.Header` carries a vectorizer module's own key. The API key is never sent to another host on a redirect, nor shown in an error |
| **Schema** | `CreateClass` with properties, vectorizers, vector index settings, named vectors and multi-tenancy; `Class`, `Classes`, `ClassExists`, `DeleteClass`, `AddProperty`; tenants |
| **Objects** | `Create`, `Get` (with vectors), `Exists`, `Replace`, `Merge`, `Delete`; `BatchCreate` with each object's failure in a `*BatchError`; `BatchDelete` by filter |
| **Search** | `Search` from a `GetRequest`: `NearVector`, `NearObject`, `BM25` and `Hybrid`, named target vectors, filters, limit, offset, cursor paging with `After`, autocut and tenants; `Count`; `GraphQL` for queries of your own |
| **Filters** | `Eq`, `Ne`, `Gt`, `Gte`, `Lt`, `Lte`, `Like`, `ContainsAny`, `ContainsAll`, `IsNull`, `And`, `Or`, over text, numbers, booleans, dates and arrays. Names are checked and values quoted, so a value cannot change a query (fuzzed) |
| **Errors** | `*weaviate.Error` with the HTTP status and Weaviate's messages; `IsNotFound`; `*GraphQLError`. A response past 64 MiB is refused |

CI tests against Weaviate 1.28 and the latest release, with API key
authentication.

## Elasticsearch and OpenSearch

Package `caduceus/elastic` is a client for Elasticsearch and OpenSearch over
their REST API, on `net/http` and `encoding/json`, standard library only, in
the same module.

```go
import "github.com/gsoultan/caduceus/elastic"

client, err := elastic.Connect(ctx, "https://elastic:secret@es1:9200,es2:9200")
if err != nil {
	return err
}
defer client.Close()

_, err = client.Index(ctx, "books", "1", Book{Title: "Dune"}, elastic.RefreshDefault)

res, err := client.Search(ctx, "books", map[string]any{
	"query": map[string]any{"match": map[string]any{"title": "dune"}},
})
for _, hit := range res.Hits.Hits {
	var b Book
	err = hit.Decode(&b)
}

nearest, err := client.KNN(ctx, "books", "embedding", queryVector, 10, 0, nil)
```

| | |
| :--- | :--- |
| **Connect** | one or more node URLs, `https://user:password@es1:9200,es2:9200`, or the schemes `elasticsearch` and `opensearch` (`elasticsearchs`, `opensearchs` for TLS); `compress`, `api_key`, `insecure`, `server_name`. Basic, API key and bearer authentication; `Config.TLS`, `Header`, `Transport` |
| **Nodes** | requests go to each node in turn; one that fails is passed over for 30 seconds. A request goes to the next node when that cannot run it twice: always when it never reached a node, and for GET, HEAD, PUT and DELETE also on a 502, 503 or 504. A POST that reached a node is never sent again |
| **Documents** | `Index` (by id, or one the cluster makes up), `Create`, `Get`, `Update` (with upsert), `Delete`; `CreateIndex`, `DeleteIndex`, `IndexExists`, `Refresh`; `Refresh` options on every write |
| **Bulk** | `Bulk` gathers index, create, update and delete writes as NDJSON in one reused buffer and returns each item's outcome, the failed ones with their error |
| **Search** | `Search` with any query DSL, hits decoded with `Hit.Decode`, totals, aggregations, highlights; `Count`; `NewScroll` reads every match a page at a time and clears the scroll when done or closed |
| **Vectors** | `KNN` runs an approximate nearest-neighbour search, with an optional filter, as Elasticsearch's `knn` on a `dense_vector` field or OpenSearch's `knn` query on a `knn_vector` field, whichever the cluster is |
| **SQL** | `SQL` through Elasticsearch SQL or the OpenSearch SQL plugin, read a page at a time by cursor, with `Scan`; parameters bound by Elasticsearch, never interpolated |
| **Errors** | `*elastic.Error` with the status, the error type, reason and root cause; `IsNotFound`, `IsConflict`. A response past `MaxResponseSize` (256 MiB) is refused rather than read. Credentials never appear in an error |

CI tests against Elasticsearch 8 and OpenSearch 2.

## Trino and Presto

Package `caduceus/trino` is a client for Trino and PrestoDB over their HTTP
client protocol, standard library only, in the same module.

```go
import "github.com/gsoultan/caduceus/trino"

client, err := trino.Connect(ctx, "trino://analyst@trino.example.com:8443/hive/sales")
if err != nil {
	return err
}
defer client.Close()

rows, err := client.Query(ctx, "SELECT region, sum(total) FROM orders WHERE day >= ? GROUP BY 1",
	trino.Date{Year: 2026, Month: 1, Day: 1})
if err != nil {
	return err
}
defer rows.Close()
for rows.Next() {
	var region, total string
	if err := rows.Scan(&region, &total); err != nil {
		return err
	}
}
return rows.Err()
```

| | |
| :--- | :--- |
| **Connect** | `trino://user:password@host:8443/catalog/schema` over HTTPS (port 443 by default), `ssl=false` or `http://` for plain HTTP (port 8080); `presto://` sends `X-Presto-` headers for PrestoDB. Options `source`, `client_tags`, `session` (`name:value,…`), `time_zone`, `access_token`, `poll_timeout`, `ssl=insecure`. A password is sent only over HTTPS, and never to another host |
| **Queries** | `Query` posts to `/v1/statement` and follows `nextUri` page by page as `Next` asks; `Exec` returns the update count. A 502, 503 or 504 is retried with backoff. Closing the rows early, or cancelling the context, sends `DELETE` to cancel the query on the coordinator |
| **Arguments** | `?` markers, sent as a prepared statement in the request's headers and run with `EXECUTE … USING`; arguments are written as SQL literals: integers, floats (NaN and the infinities too), strings, `[]byte`, `trino.Decimal`, `trino.Date`, `time.Time`, slices as `ARRAY`, and `driver.Valuer` |
| **Types** | `boolean`; the integers as `int64`; `real` and `double` as `float64`; `decimal` as a string with every digit; `varbinary` as `[]byte`; `date`, `timestamp(p)` and `timestamp(p) with time zone` as `time.Time` to the nanosecond, in their zone; `array`, `map` and `row` nested; the rest as strings. `Rows.ColumnTypes` parses each type. `Scan` converts into Go types, with `**T` or `*any` for NULL |
| **Allocations** | Each value is decoded straight into its type and boxed into an `any` only for `Values`: `Scan` into `*int64`, `*float64`, `*bool`, `*string`, `*time.Time` or their `sql.Null` types allocates only the strings it copies out, and nothing at all with `*sql.RawBytes` for text and `varbinary` |
| **Session** | A `Client` is one session: `USE`, `SET SESSION`, `RESET SESSION`, `SET ROLE`, `PREPARE` and `START TRANSACTION` are kept and sent with later queries |
| **Errors** | `*trino.Error` with Trino's error name, code, type and position. A response past 64 MiB is refused. The password never appears in an error |

CI tests against Trino 435 and the latest release, with the built-in `tpch`
and `memory` catalogs.

## Neo4j and Memgraph

Package `caduceus/neo4j` is a driver for Neo4j, and for Memgraph and the other
graph databases that speak Bolt, built the same way: Bolt and PackStream from
the wire up, standard library only, in the same module.

```go
import "github.com/gsoultan/caduceus/neo4j"

pool, err := neo4j.NewPool(ctx, "neo4j://neo4j:secret@db:7687")
if err != nil {
	return err
}
defer pool.Close()

err = pool.ExecuteWrite(ctx, func(tx *neo4j.Tx) error {
	r, err := tx.Run(ctx, "CREATE (:Person {name: $name})", map[string]any{"name": "Ada"})
	if err != nil {
		return err
	}
	_, err = r.Consume(ctx)
	return err
})

r, err := pool.Run(ctx, "MATCH p = (:Person)-[:KNOWS]->() RETURN p", nil)
for r.Next(ctx) {
	var path neo4j.Path
	err = r.Scan(&path)
}
err = r.Close(ctx)
```

| | |
| :--- | :--- |
| **Connect** | `bolt://`, `bolt+s://` (TLS) and `bolt+ssc://` (TLS, self-signed), and the same with `neo4j`, whose options are sent as the routing context; `/database`; `connect_timeout`, `fetch_size`, `user_agent` and the `pool_` options. Bolt 5.0 to 5.4 and 4.4 (with the UTC date-time patch), so Neo4j 4.4 and later and Memgraph. Basic, bearer and no authentication; LOGON on Bolt 5.1 and later. A connection goes to the one server its address names; the driver keeps no routing table |
| **Query** | `Run` streams an auto-commit query's records `fetch_size` at a time (1,000 by default) as `Next` reaches each batch's end; a result closed early has the server discard the rest. `Single`, `Collect`, `Consume`, and a `Summary` with the counters, query type, database, timings, notifications and bookmark |
| **Transactions** | `Begin`, `BeginTx` with a `TxConfig` (database, bookmarks, read only, timeout, metadata, impersonated user); BEGIN goes out with the first query, at no round trip of its own. A second query while the first's records are unread buffers them. `Commit` returns the bookmark. `BeginFunc` commits on nil and rolls back on an error or a panic |
| **Pool** | `NewPool`, `Run`, `Begin`, and `ExecuteRead` / `ExecuteWrite`, which run a function in a transaction and run it again, with jittered backoff for up to 30 seconds, on a transient error or a broken connection. Each transaction starts after the pool's last bookmark, so it reads the one before it across a cluster |
| **Types** | nodes, relationships (with both element ids on Bolt 5) and paths, their walk resolved into start and end; `Date`, `LocalTime`, `OffsetTime`, `LocalDateTime`, `time.Time` for a zoned date-time by offset or by IANA zone; `Duration` with months and days apart from seconds; `Point2D`, `Point3D`; lists and maps; any Go slice or string-keyed map as a parameter. `Record.Scan` and `Get[T]` convert to the Go type asked for, refusing what does not fit, such as 300 into an `int8` |
| **Errors** | `*neo4j.Error` with the Neo4j status code, its classification and `Retryable`; a FAILURE resets the connection at once and it stays usable. A broken connection is a `*ConnError` and is closed |
| **Cancellation** | a context that ends mid-exchange closes the connection, as Bolt has no cancel request the driver can count on; the call returns the context's error |

CI tests against Neo4j 5, Neo4j 4.4 and Memgraph.

## Packages

| Package | Contents |
| :--- | :--- |
| `caduceus` | `Conn`, `Rows`, `Row`, `Tx`, `BatchResults`, `PipelineResults`, `CopyFrom`, `CommandTag`, `CollectRows` and the `RowTo…` functions |
| `caduceus/wire` | the frontend/backend protocol, version 3.0: config, TLS, auth, framing, errors, cancel, notifications, CopyBoth |
| `caduceus/codec` | Go values to and from PostgreSQL's text and binary formats |
| `caduceus/replication` | logical replication: pgoutput decoding, stream messages, LSNs |
| `caduceus/stdlib` | the `database/sql` driver, registered as `caduceus` |
| `caduceus/mysql` | MySQL and MariaDB: `Conn`, `Pool`, `Rows`, `Row`, `Tx`, `Config` and `ParseConfig`, `CollectRows` and the `RowTo…` functions, `QueryTracer`, the client/server protocol, its logins, and both result protocols |
| `caduceus/mysql/stdlib` | the `database/sql` driver for MySQL and MariaDB, registered as `caduceus-mysql` |
| `caduceus/mysql/binlog` | binary log decoding for change data capture: events, row images, GTID sets, positions |
| `caduceus/mssql` | SQL Server and Azure SQL: `Conn`, `Pool`, `Rows`, `Row`, `Tx`, `Config` and `ParseConfig`, `CollectRows` and the `RowTo…` functions, `QueryTracer`, TDS 7.4, its TLS and login, and every data type |
| `caduceus/mssql/stdlib` | the `database/sql` driver for SQL Server, registered as `caduceus-sqlserver` |
| `caduceus/clickhouse` | ClickHouse: `Conn`, `Pool`, `Rows`, `Row`, `Batch`, `Config` and `ParseConfig`, `CollectRows` and the `RowTo…` functions, `QueryTracer`, `WithQueryID`, `WithSettings`, `PollSource`, the native protocol, LZ4 compression and its column types |
| `caduceus/clickhouse/stdlib` | the `database/sql` driver for ClickHouse, registered as `caduceus-clickhouse` |
| `caduceus/mongo` | MongoDB: `Client`, `Database`, `Collection`, `Cursor`, `Session`, `ChangeStream`, `Config` and `ParseConfig`, `CommandTracer`, OP_MSG, its logins, topology and server selection |
| `caduceus/mongo/bson` | BSON: `Marshal`, `Unmarshal`, `D`, `M`, `A`, `Raw`, `ObjectID`, `Decimal128` and the other BSON types, Extended JSON |
| `caduceus/cassandra` | Apache Cassandra and ScyllaDB: `Session`, `Iter`, `Row`, `Batch`, `Config` and `ParseConfig`, `UUID`, `Decimal`, `Duration`, `Trace`, `CommitLogSource`, `ScyllaCDCSource`, the native protocol, version 4, with LZ4, shard awareness and tablets |
| `caduceus/cockroach` | CockroachDB: `Connect`, `NewPool` and `OpenDB` without the 3.2 handshake, transaction retries (`ExecuteTx`, `ExecuteSQLTx`, `Retrier`), reads `AS OF SYSTEM TIME` (`ReadAsOf`), changefeeds as a `cdc.Source` (`ChangefeedSource`) |
| `caduceus/oracle` | Oracle Database: `Conn`, `Rows`, `Row`, `Tx`, `Config` and `ParseConfig`, `Number`, `Out`, `LogMinerSource`, TNS, TTC and the O5LOGON login |
| `caduceus/oracle/stdlib` | the `database/sql` driver for Oracle, registered as `caduceus-oracle` |
| `caduceus/arangodb` | ArangoDB: `Client`, `Config` and `ParseConfig`, `Query`, `Cursor`, `All`, documents, collections, databases and graphs, `Error`, over HTTP |
| `caduceus/gremlin` | Gremlin servers (JanusGraph, Gremlin Server, Neptune): `Client`, `Conn`, `Config` and `ParseConfig`, `Submit`, `Stream`, `Vertex`, `Edge`, `Path`, `Error`, over a WebSocket with GraphSON 3.0 |
| `caduceus/hive` | HiveServer2 and the Spark Thrift Server: `Client`, `Conn`, `Config` and `ParseConfig`, `Query`, `Rows`, `Column`, `Bind`, `Literal`, `Error`, over Thrift (binary with SASL, or HTTP) |
| `caduceus/nebula` | NebulaGraph: `Client`, `Conn`, `Config` and `ParseConfig`, `Execute`, `ResultSet`, `Vertex`, `Edge`, `Path`, `Error`, over Thrift |
| `caduceus/druid` | Apache Druid: `Client`, `Config` and `ParseConfig`, `Query`, `Rows`, `Column`, `SubmitSQLTask`, `WaitTask`, `Native`, `Error`, over HTTP |
| `caduceus/redis` | Redis and Redis Stack: `Client`, `Conn`, `Config` and `ParseConfig`, `Do`, `Pipeline`, `Batch`, RESP3 replies, `PubSub`, `NewStreamSource`, `NewKeyspaceSource`, `IndexDef`, `KNN`, `Search`, `Error` |
| `caduceus/qdrant` | Qdrant: `Client`, `Config` and `ParseConfig`, collections, `Point`, `Search`, `Filter` and its conditions, `Error`, over gRPC |
| `caduceus/milvus` | Milvus: `Client`, `Config` and `ParseConfig`, `Schema`, `Column`, `Index`, `Search`, `Query`, `ResultSet`, `Error`, over gRPC |
| `caduceus/weaviate` | Weaviate: `Client`, `Config` and `ParseConfig`, `Class`, `Object`, `GetRequest`, `Where` and its builders, `Error`, over REST and GraphQL |
| `caduceus/elastic` | Elasticsearch and OpenSearch: `Client`, `Config` and `ParseConfig`, documents, `Bulk`, `Search`, `Scroll`, `KNN`, `SQL`, `Error` |
| `caduceus/trino` | Trino and PrestoDB: `Client`, `Config` and `ParseConfig`, `Query`, `Exec`, `Rows`, `Type` and `ParseType`, `Literal`, `Assign`, `Error`, over HTTP |
| `caduceus/neo4j` | Neo4j and Memgraph: `Conn`, `Pool`, `Result`, `Record`, `Tx`, `Config` and `ParseConfig`, `Node`, `Relationship`, `Path` and the temporal and spatial types, Bolt 4.4 and 5.0 to 5.4, PackStream |
| `caduceus/cdc` | the change data capture interface every database's source implements: `Source`, `Change`, `Position`, `Acker` |
| `caduceus/pebble` | the embedded Pebble key-value store: `DB`, `Config` and `ParseConfig`, `Range`, `Scan`, `Iterator`, `Snapshot`, `Batch`; a module of its own, on Pebble, so that only a program that asks for it downloads it |
| `caduceus/gss` | Kerberos login, `wire.Config.NewGSS = gss.New`, and GSSAPI encryption with `gssencmode`; a module of its own, on gokrb5, so that only a program that asks for Kerberos downloads it |

## Testing

```bash
go test -race ./...                                   # no database needed
DATABASE_URL='postgres://…' go test -race ./...       # adds the live tests
MYSQL_URL='mysql://root:…@127.0.0.1:3306/app' go test -race ./mysql/...  # MySQL or MariaDB; the binlog tests need log_bin and binlog_format=ROW
MSSQL_URL='sqlserver://sa:…@127.0.0.1:1433?TrustServerCertificate=true' go test -race ./mssql/...  # SQL Server
CLICKHOUSE_URL='clickhouse://default:…@127.0.0.1:9000/default' go test -race ./clickhouse/...  # ClickHouse
MONGO_URL='mongodb://root:…@127.0.0.1:27017/' go test -race ./mongo/...  # MongoDB; a replica set for transactions and change streams
CASSANDRA_URL='cassandra://cassandra:…@127.0.0.1:9042' CASSANDRA_CDC_DIR=/var/lib/cassandra/cdc_raw go test -race ./cassandra/...  # Cassandra or ScyllaDB
COCKROACH_URL='postgres://root@127.0.0.1:26257/defaultdb?sslmode=disable' go test -race ./cockroach/...  # CockroachDB
ORACLE_URL='oracle://app:…@127.0.0.1:1521/FREEPDB1' ORACLE_LOGMINER_URL='oracle://system:…@127.0.0.1:1521/FREEPDB1' go test -race ./oracle/...  # Oracle
ARANGO_URL='arangodb://root:secret@127.0.0.1:8529' go test -race ./arangodb/...  # ArangoDB
GREMLIN_URL='gremlin://127.0.0.1:8182/gremlin' go test -race ./gremlin/...  # JanusGraph or Gremlin Server
HIVE_URL='hive://127.0.0.1:10000/default' go test -race ./hive/...  # HiveServer2 or the Spark Thrift Server
NEBULA_URL='nebula://root:nebula@127.0.0.1:9669' NEBULA_STORAGE=storaged0:9779 go test -race ./nebula/...  # NebulaGraph
DRUID_URL='druid://127.0.0.1:8888' go test -race ./druid/...  # Druid
REDIS_URL='redis://:pass@127.0.0.1:6379' go test -race ./redis/...  # Redis
(cd pebble && go test -race ./... && go test -bench . -benchmem ./...)  # Pebble, embedded: no server needed
(cd pebble/upgrade && go test -race ./...)  # moving a Pebble v1 store forward
QDRANT_URL='qdrant://127.0.0.1:6334?api_key=…' go test -race ./qdrant/...  # Qdrant
MILVUS_URL='milvus://root:Milvus@127.0.0.1:19530' go test -race ./milvus/...  # Milvus
WEAVIATE_URL='weaviate://key@127.0.0.1:8080' go test -race ./weaviate/...  # Weaviate
ELASTIC_URL='http://elastic:…@127.0.0.1:9200' go test -race ./elastic/...  # Elasticsearch or OpenSearch
TRINO_URL='http://test@127.0.0.1:8080' go test -race ./trino/...  # Trino
NEO4J_URL='neo4j://neo4j:…@127.0.0.1:7687' go test -race ./neo4j/...  # Neo4j or Memgraph
```

Two more variables add tests that need more than one server. `POOLER_URL`
names a pooler in transaction mode in front of the same server, such as
nextar's gpoolproxy, for the tests of what such a pooler does to a statement
and to a `Pool`. `STANDBY_URL` names a hot standby,
which is the one place a server refuses a `BEGIN`, and which with
`DATABASE_URL` tests `target_session_attrs`. `DATABASE_URL_SCRAM`,
`DATABASE_URL_MD5` and `DATABASE_URL_PLAIN` name roles that log in with
SCRAM-SHA-256, MD5 and a cleartext password, over TLS (`sslmode=require`), for
the tests of `require_auth` and `channel_binding`.

## License

MIT
