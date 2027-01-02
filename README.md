# goncordia

[![CI](https://github.com/kirimatt/goncordia/actions/workflows/ci.yml/badge.svg)](https://github.com/kirimatt/goncordia/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/kirimatt/goncordia/graph/badge.svg)](https://codecov.io/gh/kirimatt/goncordia)
[![Go Reference](https://pkg.go.dev/badge/github.com/kirimatt/goncordia/v2.svg)](https://pkg.go.dev/github.com/kirimatt/goncordia/v2)
[![GitHub release](https://img.shields.io/github/v/tag/kirimatt/goncordia?label=version)](https://github.com/kirimatt/goncordia/releases)
[![Go version](https://img.shields.io/github/go-mod/go-version/kirimatt/goncordia)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Mentioned in Awesome Go](https://awesome.re/mentioned-badge.svg)](https://github.com/avelino/awesome-go#messaging)
[![Context7](https://img.shields.io/badge/Context7-%2Fkirimatt%2Fgoncordia-blue)](https://context7.com/kirimatt/goncordia)

[Documentation](https://goncordia.docs7.io) · [Changelog](CHANGELOG.md) · [API reference](https://pkg.go.dev/github.com/kirimatt/goncordia/v2) · [Migrating to v2](MIGRATING_TO_V2.md) · [Who uses it](ADOPTERS.md)

**A background job queue for Go that runs on the database you already have.**
Enqueue jobs in the same transaction as your data, process them with retries,
schedules, and priorities, and await a job's typed result when you need it —
on Postgres, MySQL, MariaDB, SQLite, MongoDB, Redis, Cassandra, ClickHouse,
DynamoDB, Firestore, or in memory. No new broker to run.

Use it for the jobs a Go service sends to the background: emails and
notifications, webhooks, report and thumbnail generation, syncing with
external APIs, and periodic cleanups. It covers the role of Sidekiq or Celery
in Go, plus the transactional outbox pattern.

One `Driver[TTx]` interface, parameterized by your database library's native
transaction type (`pgx.Tx`, `*sql.Tx`, `*gorm.DB`, `bun.Tx`, `*mongo.Session`,
…), connects the client and workers to storage without an adapter layer.

`EnqueueTx` implements the [transactional outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html): the job is written inside your existing transaction and becomes visible to workers only after commit. If the transaction rolls back, the job disappears — no separate relay process, no dual-write risk.

```go
tx, _ := pool.Begin(ctx)
_, _ = queries.CreateOrder(ctx, tx, order)
_, _ = client.EnqueueTx(ctx, tx, SendConfirmationArgs{OrderID: order.ID}, nil)
tx.Commit(ctx)  // job and order appear atomically
```

---

## Features

- **Transactional inserts** — `EnqueueTx` shares your existing transaction; the job appears if and only if that transaction commits
- **Scheduled jobs** — `InsertOpts.RunAt` for future execution
- **Priority queues** — higher priority processed first within a queue
- **Unique jobs** — deduplicate by kind, args, queue, or time window
- **Retry with backoff** — exponential (default), fixed, or custom `RetryPolicy`
- **Crash recovery** — abandoned `running` jobs are automatically returned to the queue
- **Execution controls** — global and per-kind concurrency, per-job timeouts, stable worker IDs
- **Pipelines** — serialize jobs sharing a `PipelineID` locally or, optionally, across worker processes
- **Fair multi-queue scheduling** — weighted round-robin with per-queue concurrency and composable local/global execution rate limits
- **Payload evolution** — versioned payloads with ordered upcasters and permanent decode failures
- **Batch enqueue** — shared options or independent per-item options, with transactional variants
- **Futures** — enqueue a job and `Await` the value its handler returns, with local wake-up and polling fallback; `Call` runs a one-shot job like a function call
- **Retention by default** — old completed, cancelled, and discarded jobs and future results are pruned under a leader lease
- **Queue pause/resume** — drain a queue without stopping workers
- **Push notifications** — LISTEN/NOTIFY (Postgres), Change Streams (MongoDB), Pub/Sub (Redis); polling fallback elsewhere
- **SKIP LOCKED** — lock-free concurrent fetching on Postgres and MySQL
- **Periodic / cron jobs** — lease-based single-leader scheduling across multiple instances
- **Admin and metrics** — embeddable dashboard, JSON API, health probes, and Prometheus endpoint
- **`clock.Manual`** — injected deterministic time for clients, workers, schedulers, and drivers

---

## Backends

| Driver | Package | Tx type | Atomic insert | Notes |
|---|---|---|---|---|
| PostgreSQL (pgx v5) | `driver/pgxv5` | `pgx.Tx` | ✅ | LISTEN/NOTIFY, lease leadership, SKIP LOCKED |
| PostgreSQL / MySQL / MariaDB / SQLite | `driver/stdlib` | `*sql.Tx` | ✅ | pgx stdlib, go-sql-driver/mysql (MySQL 8, MariaDB 10.6+, Dolt; not TiDB), modernc sqlite |
| gorm | `driver/gorm` | `*gorm.DB` | ✅ | thin adapter over stdlib |
| bun | `driver/bun` | `bun.Tx` | ✅ | thin adapter over stdlib |
| MongoDB 4.0+ | `driver/mongodbv2` | `*mongo.Session` (mongo-driver v2) | ✅ | replica set required |
| MongoDB 4.0+ (deprecated) | `driver/mongodb` | `mongo.SessionContext` (mongo-driver v1) | ✅ | use `driver/mongodbv2` |
| Redis | `driver/redis` | `NoTx` | ❌ | at-least-once; Pub/Sub notifications; Valkey, KeyDB, Dragonfly, Garnet (see below) |
| Cassandra 3.11+ | `driver/cassandra` | `NoTx` | ❌ | LWT claiming; ScyllaDB / DSE compatible |
| ClickHouse 23+ | `driver/clickhouse` | `NoTx` | ❌ | ReplacingMergeTree; at-least-once |
| Amazon DynamoDB | `driver/dynamodb` | `NoTx` | ❌ | conditional writes; at-least-once |
| Cloud Firestore | `driver/firestore` | `*firestore.Transaction` | ✅ | RunTransaction; composite index required |
| In-memory | `driver/memory` | `memory.NoTx` | ❌ | synchronized operations, no rollback; for tests |

---

## How it compares

| | goncordia | [River](https://github.com/riverqueue/river) | [Asynq](https://github.com/hibiken/asynq) | [Machinery](https://github.com/RichardKnop/machinery) |
|---|---|---|---|---|
| Backends | Postgres, MySQL, SQLite, MongoDB, Redis, Cassandra, ClickHouse, DynamoDB, Firestore, memory | **PostgreSQL only** | **Redis only** | Redis, RabbitMQ, SQS, MongoDB |
| Transactional insert (outbox pattern) | ✅ where backend supports tx | ✅ Postgres only | ❌ | ❌ |
| Generic `Driver[TTx]` interface | ✅ | ✅ (Postgres only) | — | — |
| Scheduled / cron jobs | ✅ | ✅ | ✅ | ✅ |
| Unique jobs | ✅ | ✅ | ✅ | ❌ |
| Priority queues | ✅ | ✅ | ✅ | ❌ |
| New-job wake-up | ✅ LISTEN/NOTIFY, Change Streams, Pub/Sub; polling elsewhere | ✅ LISTEN/NOTIFY | ❌ polling (`TaskCheckInterval`, 1 s) | ✅ blocking pop on Redis (`BLPOP`); broker-dependent |
| Web UI | ✅ embeddable | ✅ (River UI, Pro) | ✅ (asynqmon) | ❌ |
| Await a job's typed result | ✅ `future.Func.Call` / `Await` | ❌ | stores results, no await | ✅ `AsyncResult.Get` |
| Unit tests without Docker | ✅ in-memory driver + `gontest` | needs Postgres | needs Redis | needs a broker |
| Workflow primitives (chains, chords) | ❌ | ❌ | ❌ | ✅ |

### Performance

Same workloads on the same servers, every library with its default settings
(full method, `-tuned` variants and latency in
[Against river, asynq and machinery](#against-river-asynq-and-machinery);
code in [`bench/compare`](bench/compare)). Jobs per second, higher is better:

| Postgres | goncordia (pgxv5) | River | River, 10 ms fetch interval |
|---|---|---|---|
| Enqueue, one per call | **1,044** | 671 | 670 |
| Enqueue, batches of 100 | 31,237 | 34,427 | **34,827** |
| Drain 20,000 jobs, 10 workers | **5,801** | 99 | 4,726 |
| Drain 20,000 jobs, 100 workers | 20,610 | 999 | **22,588** |
| Idle pickup latency, p50 | **2.8 ms** | 100 ms | 15 ms |

| Redis | goncordia (redis) | Asynq | Machinery |
|---|---|---|---|
| Enqueue, one per call | 3,232 | **3,669** | 1,910 |
| Enqueue, batches of 100 | **61,826** | no batch API | no batch API |
| Drain 20,000 jobs, 10 workers | **11,450** | 3,040 | 2,263 |
| Drain 20,000 jobs, 100 workers | **21,205** | 3,021 | 2,243 |
| Idle pickup latency, p50 | **0.7 ms** | 1,036 ms | 1.6 ms |

On Postgres goncordia is on par with River once River's fetch interval is
lowered (River's default 100 ms `FetchCooldown` caps a drain at about
10 × workers jobs/s); River is ~10% ahead on batch inserts and on a drain with
100 workers. On Redis goncordia drains 4–9× faster than Asynq and Machinery;
Asynq is ~10% ahead on single inserts. Asynq's idle latency follows its
`TaskCheckInterval` (1 s by default; 11 ms with 10 ms). Every drain is checked
for exactly-once execution; no library ran a job twice. Other goncordia
backends are not in this table because River runs only on Postgres and Asynq
only on Redis; their own numbers are in [Benchmarks](#benchmarks).

**Choose goncordia** when you want the transactional outbox pattern and don't want to introduce Redis or a dedicated Postgres instance — it works with whatever database your application already uses. It also fits when a caller needs the value a background job returns (`future.Func.Call`), or when you want unit tests of enqueue and worker code without Docker.

**Choose River** if you're on Postgres and want a mature, battle-tested library with a polished UI and a professional support tier.

**Choose Asynq** if Redis is already in your stack, you don't need transactional inserts, and you want a built-in web dashboard.

**Choose Machinery** if you need Celery-style workflow primitives (chains, chords, groups) across RabbitMQ or SQS.

Moving over from one of them? Migration guides: [Asynq](https://goncordia.docs7.io/migrating-from-asynq), [River](https://goncordia.docs7.io/migrating-from-river), [Machinery](https://goncordia.docs7.io/migrating-from-machinery).

---

## Using goncordia with AI coding agents

Up-to-date, version-specific docs for Cursor, Claude Code, Copilot, Windsurf
and other agents:

- **Context7 MCP**: library ID `/kirimatt/goncordia`. With the
  [Context7 MCP server](https://github.com/upstash/context7) installed, add
  `use context7` or `use library /kirimatt/goncordia` to your prompt.
  Versions are indexed per release (`/kirimatt/goncordia/v2.11.1`).
- **Plain text, no MCP**: [context7.com/kirimatt/goncordia/llms.txt](https://context7.com/kirimatt/goncordia/llms.txt)
  (add `?topic=EnqueueTx` to narrow it) and
  [goncordia.docs7.io/llms.txt](https://goncordia.docs7.io/llms.txt).
- **In your repository**: copy the rules from [AGENTS.md](AGENTS.md) into
  your own `AGENTS.md` / `CLAUDE.md` / `.cursor/rules`, so the agent uses
  `EnqueueTx`, the `/v2` import paths and the in-memory test driver.

### Let the agent operate your queue (MCP server)

The [`mcpserver`](mcpserver) module serves your queues and jobs over MCP, so an
agent can find failed jobs, read their errors and retry them, without you
opening the dashboard:

```go
import "github.com/kirimatt/goncordia/mcpserver/v2"

srv := mcpserver.New(d)                                  // read-only tools
mux.Handle("/mcp", requireAdmin(mcpserver.Handler(srv))) // or srv.Run(ctx, &mcp.StdioTransport{})
```

Tools: `list_queues`, `list_jobs`, `get_job`, `get_metrics`, and with
`mcpserver.WithWriteTools()` also `retry_job`, `reschedule_job`, `cancel_job`,
`delete_job`, `pause_queue`, `resume_queue`. Payloads are hidden by default.
See [the MCP guide](https://goncordia.docs7.io/mcp).

## Installation

Requires Go 1.26 or newer.

```bash
go get github.com/kirimatt/goncordia/v2@v2.11.1
```

Pick a driver:

```bash
# PostgreSQL via pgx v5
go get github.com/kirimatt/goncordia/driver/pgxv5/v2@v2.10.1

# PostgreSQL / MySQL / MariaDB / SQLite via database/sql
go get github.com/kirimatt/goncordia/driver/stdlib/v2@v2.10.2

# gorm adapter
go get github.com/kirimatt/goncordia/driver/gorm/v2@v2.9.1

# bun adapter
go get github.com/kirimatt/goncordia/driver/bun/v2@v2.9.1

# MongoDB (replica set required)
go get github.com/kirimatt/goncordia/driver/mongodbv2/v2@v2.10.2

# Redis
go get github.com/kirimatt/goncordia/driver/redis/v2@v2.9.2

# Cassandra / ScyllaDB
go get github.com/kirimatt/goncordia/driver/cassandra/v2@v2.10.2

# ClickHouse
go get github.com/kirimatt/goncordia/driver/clickhouse/v2@v2.10.1

# Amazon DynamoDB
go get github.com/kirimatt/goncordia/driver/dynamodb/v2@v2.10.1

# Cloud Firestore
go get github.com/kirimatt/goncordia/driver/firestore/v2@v2.10.1
```

The root v1 module intentionally does not download every database SDK. Driver,
OpenTelemetry, and testing dependencies arrive only when their submodule is
selected. See [Migrating to v2](MIGRATING_TO_V2.md) for upgrade commands.

---

## Quick start

### PostgreSQL (pgx v5)

```go
import (
    "github.com/kirimatt/goncordia/v2"
    "github.com/kirimatt/goncordia/v2/core"
    pgxdriver "github.com/kirimatt/goncordia/driver/pgxv5/v2"
    "github.com/jackc/pgx/v5/pgxpool"
)

pool, _ := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
defer pool.Close()
d := pgxdriver.New(pool)
d.Migrate(ctx)

type SendEmailArgs struct {
    To      string `json:"to"`
    Subject string `json:"subject"`
}
func (SendEmailArgs) Kind() string { return "send_email" }

registry := core.NewRegistry()
core.RegisterWorker(registry, core.WorkerFunc[SendEmailArgs](
    func(ctx context.Context, job *core.Job[SendEmailArgs]) error {
        return sendEmail(job.Args.To, job.Args.Subject)
    },
), core.WorkerOpts{MaxRetry: 5})

client := pgxdriver.NewClient(d, goncordia.ClientConfig{})
client.Enqueue(ctx, SendEmailArgs{To: "user@example.com", Subject: "Welcome"}, nil)

wp := pgxdriver.NewWorkerPool(d, registry, goncordia.WorkerConfig{
    Queues:      []string{"default"},
    Concurrency: 10,
})
wp.Start(ctx)  // blocks

shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()
_ = wp.Shutdown(shutdownCtx) // reports an incomplete drain
```

### Transactional insert (PostgreSQL)

```go
tx, _ := pool.Begin(ctx)
_, _ = queries.CreateOrder(ctx, tx, orderParams)
_, _ = client.EnqueueTx(ctx, tx, SendConfirmationArgs{OrderID: id}, nil)
tx.Commit(ctx)  // job and order are atomic
```

### MongoDB

```go
import (
    mongodriver "github.com/kirimatt/goncordia/driver/mongodbv2/v2"
    "go.mongodb.org/mongo-driver/v2/mongo"
    "go.mongodb.org/mongo-driver/v2/mongo/options"
)

client, _ := mongo.Connect(options.Client().ApplyURI(os.Getenv("MONGO_URI")))
defer client.Disconnect(ctx)
d, err := mongodriver.New(ctx, client, "myapp")  // fails if not a replica set
d.Migrate(ctx)

mqClient := mongodriver.NewClient(d, goncordia.ClientConfig{})

// Transactional insert: the transaction type is *mongo.Session
session, _ := client.StartSession()
defer session.EndSession(ctx)
_, err = session.WithTransaction(ctx, func(ctx context.Context) (any, error) {
    if _, err := db.Collection("orders").InsertOne(ctx, order); err != nil {
        return nil, err
    }
    return mqClient.EnqueueTx(ctx, session, SendConfirmationArgs{OrderID: order.ID}, nil)
})
```

`driver/mongodb` is the same driver on the deprecated mongo-driver v1, with
`mongo.SessionContext` as the transaction type. Both use the same collections
and document format, so you can switch processes one by one: replace the
import, connect with mongo-driver v2, and pass the session to `EnqueueTx`.

### gorm

```go
import (
    gormdriver "github.com/kirimatt/goncordia/driver/gorm/v2"
    "gorm.io/gorm"
)

d, _ := gormdriver.New(db)  // db is *gorm.DB
d.Migrate(ctx)

client := gormdriver.NewClient(d, goncordia.ClientConfig{})

db.Transaction(func(tx *gorm.DB) error {
    tx.Create(&order)
    client.EnqueueTx(ctx, tx, SendConfirmationArgs{OrderID: order.ID}, nil)
    return nil  // commit — job appears atomically with the order
})
```

### bun

```go
import (
    bundriver "github.com/kirimatt/goncordia/driver/bun/v2"
    "github.com/uptrace/bun"
)

d := bundriver.New(db)  // db is *bun.DB
d.Migrate(ctx)

client := bundriver.NewClient(d, goncordia.ClientConfig{})

tx, _ := db.BeginTx(ctx, nil)
tx.NewInsert().Model(&order).Exec(ctx)
client.EnqueueTx(ctx, tx, SendConfirmationArgs{OrderID: order.ID}, nil)
tx.Commit()
```

### Redis

```go
import (
    redisdriver "github.com/kirimatt/goncordia/driver/redis/v2"
    "github.com/redis/go-redis/v9"
)

rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
defer rdb.Close()
d := redisdriver.New(rdb)
d.Migrate(ctx)  // verifies connectivity, rejects allkeys-* eviction, backfills the admin index

client := redisdriver.NewClient(d, goncordia.ClientConfig{})
client.Enqueue(ctx, SendEmailArgs{To: "user@example.com", Subject: "Welcome"}, nil)

// EnqueueTx is not supported on the Redis driver:
// there is no rollback guarantee. Use Enqueue (post-commit pattern) instead.
```

Jobs and results are Redis keys without a TTL. Under an `allkeys-*`
`maxmemory-policy`, Redis may evict them under memory pressure, silently
dropping pending jobs and stored results, so `Migrate` fails with
`redisdriver.ErrEvictionPolicy`. Use `noeviction` (writes fail loudly when
memory is full) or a `volatile-*` policy, which never touches keys without a
TTL. `redisdriver.WithAllowEviction()` disables the check; when `CONFIG` is
blocked, as on some managed services, the check is skipped. If a result is
evicted anyway, `Await` returns `future.ErrResultLost` rather than the
misleading `future.ErrNoResult`.

Redis-compatible servers the suite passes on (Valkey, Dragonfly, Garnet, Kvrocks and KiviDB run in CI):

| Server | Setup |
|---|---|
| Valkey 8, KeyDB, Apache Kvrocks | none |
| Dragonfly | start with `--default_lua_flags=allow-undeclared-keys`: the scripts read job keys found in the indexes, which Dragonfly rejects by default |
| Garnet 2.2+ | start with `--lua --lua-transaction-mode`: without the second flag Garnet runs Lua scripts non-atomically, and two scripts can overwrite each other's changes to a job |
| KiviDB 1.3+ | use the `kividb/kividb:latest-full` image, the default one has no Lua; it listens on port 6380 |

Redis Cluster is not supported: the scripts touch keys in more than one hash slot.

`Migrate` also builds the retention indexes for jobs written before v2.5.0.
During a rolling upgrade, older instances keep finalizing jobs without
indexing them, so run `Migrate` once more after every instance is upgraded.

### Cassandra / ScyllaDB

```go
import (
    cassandradriver "github.com/kirimatt/goncordia/driver/cassandra/v2"
    "github.com/gocql/gocql"
)

cluster := gocql.NewCluster("localhost")
cluster.Keyspace = "myapp"  // keyspace must already exist
session, _ := cluster.CreateSession()
defer session.Close()

d := cassandradriver.New(session)
d.Migrate(ctx)  // creates tables and runs idempotent lookup backfills

client := cassandradriver.NewClient(d, goncordia.ClientConfig{})
client.Enqueue(ctx, SendEmailArgs{To: "user@example.com", Subject: "Welcome"}, nil)

// EnqueueTx returns an unsupported-operation error on Cassandra.
// Enqueue after the business transaction commits and keep workers idempotent.
```

CI runs the suite on Cassandra 4.1 and on ScyllaDB. On ScyllaDB create the
keyspace with `NetworkTopologyStrategy`: keyspaces with tablets reject
`SimpleStrategy`.

### Compatible servers that do not work

Checked by running the driver suites against them (December 2026):

| Server | Driver | Why |
|---|---|---|
| TiDB 8.5 | `driver/stdlib` (MySQL) | ignores the locks of `FOR UPDATE SKIP LOCKED` (pingcap/tidb#69720), so two workers could claim one job; `Migrate` returns `stdlib.ErrUnsupportedServer` |
| CockroachDB | `driver/pgxv5` | no `pg_advisory_lock` |
| YugabyteDB 2026.1 | `driver/pgxv5` | LISTEN/NOTIFY is disabled |
| ScyllaDB Alternator | `driver/dynamodb` | no `TransactWriteItems` |
| FerretDB 2 | `driver/mongodbv2` | no replica set, so no transactions |

### ClickHouse

```go
import (
    clickhousedriver "github.com/kirimatt/goncordia/driver/clickhouse/v2"
    "github.com/ClickHouse/clickhouse-go/v2"
)

conn, _ := clickhouse.Open(&clickhouse.Options{
    Addr: []string{"localhost:9000"},
    Auth: clickhouse.Auth{Database: "myapp"},
})
defer conn.Close()

d := clickhousedriver.New(conn)
d.Migrate(ctx)  // creates ReplacingMergeTree tables (idempotent)

client := clickhousedriver.NewClient(d, goncordia.ClientConfig{})
client.Enqueue(ctx, SendEmailArgs{To: "user@example.com", Subject: "Welcome"}, nil)

// ClickHouse has no transactions. Jobs use at-least-once delivery — workers
// should be idempotent. Best suited for high-throughput analytics pipelines.
```

### Amazon DynamoDB

```go
import (
    "github.com/aws/aws-sdk-go-v2/config"
    "github.com/aws/aws-sdk-go-v2/service/dynamodb"
    dynamodbdriver "github.com/kirimatt/goncordia/driver/dynamodb/v2"
)

cfg, _ := config.LoadDefaultConfig(ctx)
svc := dynamodb.NewFromConfig(cfg)

d := dynamodbdriver.New(svc)
d.Migrate(ctx)  // creates goncordia_jobs, _uniq, _queues, _leaders, _schedule_cursors, _job_results (idempotent)

client := dynamodbdriver.NewClient(d, goncordia.ClientConfig{})
client.Enqueue(ctx, SendEmailArgs{To: "user@example.com", Subject: "Welcome"}, nil)

// DynamoDB has no cross-table transactions. EnqueueTx returns an error.
// Unique-key deduplication uses PutItem with attribute_not_exists condition.
// Jobs are claimed with conditional UpdateItem — safe for concurrent workers.
```

### Cloud Firestore

```go
import (
    "cloud.google.com/go/firestore"
    firestoredriver "github.com/kirimatt/goncordia/driver/firestore/v2"
)

fsClient, _ := firestore.NewClient(ctx, "my-gcp-project")
defer fsClient.Close()
d := firestoredriver.New(fsClient)
// Migrate is a no-op; create two composite indexes in Firebase console:
//   collection: goncordia_jobs, fields: queue (ASC), state (ASC), run_at (ASC)
//   collection: goncordia_jobs, fields: state (ASC), finalized_at (ASC)   // retention
d.Migrate(ctx)

client := firestoredriver.NewClient(d, goncordia.ClientConfig{})

// Transactional — job is enqueued atomically with business writes:
fsClient.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
    tx.Create(orders.Doc(id), orderData)
    _, err := client.EnqueueTx(ctx, tx, SendConfirmationArgs{OrderID: id}, nil)
    return err
})
```

### SQLite (no Docker, good for tests)

```go
import (
    _ "modernc.org/sqlite"
    stdlibdriver "github.com/kirimatt/goncordia/driver/stdlib/v2"
)

db, _ := sql.Open("sqlite", "./jobs.db")
defer db.Close()
db.SetMaxOpenConns(1)  // SQLite: single writer

d := stdlibdriver.New(db, stdlibdriver.SQLite)
d.Migrate(ctx)
```

All driver constructors are non-owning: a client, pool, connection, database,
or session passed to `New` remains the caller's responsibility. `Driver.Close`
only releases resources created internally by a driver and never closes the
supplied resource.

`Migrate` may be called concurrently during a rolling deployment. PostgreSQL
and MySQL use database advisory locks, while SQLite holds an immediate write
transaction across the complete migration set. Cassandra, ClickHouse, MongoDB,
DynamoDB, Redis, and Firestore use idempotent server-side schema operations;
DynamoDB also waits for tables created by another instance to become active.

---

## Job lifecycle

```
available ──► running ──► completed
                │
                ├──► retryable ──► available  (scheduled retry)
                └──► discarded               (max retries exhausted)

available ──► cancelled   (via JobCancel)
scheduled ──► running     (claimed once run_at is reached)
```

---

## InsertOpts

```go
maxRetry := 3
client.Enqueue(ctx, SendEmailArgs{To: "user@example.com", Subject: "Welcome"}, &core.InsertOpts{
    Queue:    "critical",                    // override default queue
    Priority: 10,                            // higher = processed first
    RunAt:    time.Now().Add(time.Hour),     // schedule for later

    UniqueOpts: &core.UniqueOpts{            // deduplicate
        ByArgs:  true,
        ByQueue: true,
        Key:     "welcome-email",           // optional caller-defined dimension
        ByPeriod: 24 * time.Hour,            // fixed UTC-aligned windows
        Forever:  false,                     // true keeps the key after finalization
    },

    MaxRetry: &maxRetry,
    Tags:     []string{"user:42"},
})
```

Unique jobs are global by default: the same canonical key is rejected even if
the second enqueue targets another queue. Set `ByQueue` to include the queue in
the key and allow one active job per queue. `ByArgs`, `Key`, and `ByPeriod` add
the serialized arguments, a caller-defined value, and the start of a fixed UTC
window respectively. The stored key is a bounded SHA-256 digest, so large job
arguments or caller keys do not expand database indexes. Completed, discarded,
and cancelled jobs release their key.

Set `Forever` for durable idempotency keys that must survive completion,
discard, or cancellation. An explicit job deletion still releases the key.

ClickHouse uniqueness is best-effort because concurrent inserts cannot be
serialized by `ReplacingMergeTree`. Cassandra uses an LWT reservation followed
by job writes; failed writes are compensated, but a process crash between them
can leave an orphaned reservation that must be removed operationally.

---

## WorkerConfig

```go
goncordia.WorkerConfig{
	Queues:          []string{"default", "critical"},
	QueuePolicies: map[string]goncordia.QueuePolicy{
		"critical": {Weight: 4, Concurrency: 12},
		"default": {
			Weight: 1,
			KeyConcurrency: []goncordia.KeyConcurrencyLimit{
				{Key: goncordia.RateLimitKeyTag, TagPrefix: "tenant:", Limit: 2},
			},
			RateLimits: []goncordia.QueueRateLimit{
				{Limit: 10, Period: time.Second, Burst: 2},
				{Limit: 300, Period: time.Minute, Burst: 10, Key: goncordia.RateLimitKeyKind},
				{Limit: 5_000, Period: 24 * time.Hour, Scope: goncordia.RateLimitScopeGlobal},
				{Limit: 10_000, Period: 24 * time.Hour, Mode: goncordia.RateLimitModeFixedWindow},
			},
		},
	},
    Concurrency:     20,
    MaxPending:      80,                             // claimed jobs waiting/running; defaults to 4x concurrency
    WorkerID:        "mailer-eu-1",                  // generated when empty
    PollInterval:    500 * time.Millisecond,         // fallback when no push notifications
    RetryPolicy:     core.ExponentialRetry{Base: time.Second, Max: time.Hour},
    ShutdownTimeout: 30 * time.Second,
    StuckJobTimeout: time.Hour,                       // negative disables rescue
    RescueInterval: time.Minute,
	HeartbeatInterval: 20 * time.Minute,              // defaults to one third of StuckJobTimeout
	DistributedPipelines: true,                        // optional cross-process PipelineID lock
	PipelineLeaseDuration: 30 * time.Second,
	RateLimitPollInterval: time.Second,                 // maximum global-permit retry interval
	RequireLifecyclePersistence: true,
	RequireStrictOrdering: true,
    Clock:           clock.NewManual(time.Now()),     // omit in production; inject for tests
    ErrorHandler:    func(err error) { logger.Error("worker", "err", err) },
}

// Per-kind defaults and limits are configured at registration.
core.RegisterWorker(registry, worker, core.WorkerOpts{
    MaxRetry: 3, Timeout: 30 * time.Second, Concurrency: 4,
})
```

Running claims are fenced by worker ID and attempt number. `attempted_at` remains
the immutable claim time and `started_at` records handler entry; active and waiting claims renew `lease_expires_at`,
so rescue does not duplicate healthy long-running work. `Shutdown(ctx)` stops
new claims, keeps active heartbeats alive, and returns `ctx.Err()` if the drain
does not finish. Cancelling the pool context yields an interrupted claim without
consuming an attempt.

See the [graceful shutdown guide](https://goncordia.docs7.io/graceful-shutdown) for a runnable API and worker pair and the order to stop them.

Create the pool with `NewWorkerPoolChecked` when configuration errors must be
reported before startup. The source-compatible `NewWorkerPool` reports the same
error from `Start`.

`QueuePolicy.RateLimits` are combined: a handler starts only after every rule
has granted a permit. `Limit` and `Period` express the sustained rate, while
`Burst` controls how many starts may happen without spacing (default 1). Periods
are ordinary Go durations, so second, minute, hour, and day limits use
`time.Second`, `time.Minute`, `time.Hour`, and `24*time.Hour` respectively.

Set `Key` to `RateLimitKeyKind`, `RateLimitKeyPipeline`, or `RateLimitKeyTag`
for independent budgets. Tag policies select the first lexical tag matching
`TagPrefix`; missing tags share an explicit bucket. `KeyConcurrency` applies
the same dimensions to local execution concurrency.

Smooth rules use GCRA. Set `Mode: RateLimitModeFixedWindow` for counters that
reset on UTC-aligned `Period` boundaries; fixed windows ignore `Burst`.

Local rules coordinate one `WorkerPool`. Set `Scope: RateLimitScopeGlobal` to
coordinate all pools that share the same backend, queue name, and rule. Global
permits use an O(1) compare-and-swap cursor and return an exact retry time.
Waiting jobs retain and heartbeat their claims, consume at most one execution
slot per rate-limited queue, and yield without entering the handler during
shutdown.

ClickHouse is rejected for global rate limits and distributed pipelines because
it cannot provide the required linearizable CAS/lease guarantees.

Policies can be replaced while a pool is running:

```go
err := pool.UpdateQueuePolicy("default", goncordia.QueuePolicy{
    RateLimits: []goncordia.QueueRateLimit{{Limit: 20, Period: time.Second}},
})
```

The update is atomic for future starts and wakes existing rate-limit waiters.

SQL, MongoDB, memory, and ClickHouse apply `priority DESC`, `run_at ASC`,
`created_at ASC`, and `id ASC` before limiting. DynamoDB, Firestore, Cassandra,
and Redis use a bounded due-candidate page because their native ready/due index
cannot express the full two-dimensional order. Set `RequireStrictOrdering` to
reject a non-strict driver instead of accepting that tradeoff.

### Enqueue admission

```go
admission, err := goncordia.NewQueueDepthAdmission(d, map[string]int64{
    "default": 50_000,
})
client := goncordia.NewClient(d, goncordia.ClientConfig{Admission: admission})
```

Rejected writes wrap `ErrAdmissionRejected` and expose a typed
`*QueueFullError`. Queue-depth admission is portable backpressure, not an exact
quota: the statistics read and subsequent insert are not atomic.

---

## Batch enqueue and pipelines

Use `EnqueueBatch` when each job needs independent options; `EnqueueBatchTx`
keeps the whole batch inside the caller's native transaction.

```go
client.EnqueueBatch(ctx, []goncordia.InsertRequest{
    {Args: ResizeImageArgs{ID: "cover"}, Opts: &core.InsertOpts{Priority: 10}},
    {Args: IndexBookArgs{ID: "book-42"}, Opts: &core.InsertOpts{PipelineID: "book-42"}},
})
```

Jobs with the same non-empty `PipelineID` run sequentially in claim order inside
one `WorkerPool`. Set `DistributedPipelines: true` to extend the guarantee across
worker processes sharing the same driver. The pool renews an ownership-fenced
lease while the handler runs and cancels the handler context if renewal is lost.

### Futures: waiting for a job's result

The `future` package lets a producer enqueue a job and wait for the value its
handler returns. Declare a `Task` once to tie the job arguments to the result
type; workers register a handler for it, and application code gets a bound
`Func` that it calls without type parameters. The value is JSON-encoded and
stored before the job is marked completed.

**Contract** — shared by producers and workers:

```go
import "github.com/kirimatt/goncordia/v2/future"

type ResizeArgs struct{ ImageID string }

func (ResizeArgs) Kind() string { return "resize" }

var Resize = future.Define[ResizeArgs, Thumbnail]()
```

**`main`** — wiring only:

```go
m, err := future.New(d, future.Config{PollInterval: 500 * time.Millisecond})

registry := core.NewRegistry()
Resize.Register(registry, m, resizeHandler, core.WorkerOpts{}) // func(ctx, *core.Job[ResizeArgs]) (Thumbnail, error)

wp := pgxdriver.NewWorkerPool(d, registry, goncordia.WorkerConfig{
    // Wakes local Await calls the moment a job finishes.
    Observer: goncordia.WorkerObservers(instrumentation, m),
})
go wp.Start(ctx)

client := pgxdriver.NewClient(d, goncordia.ClientConfig{})
gallery := &Gallery{resize: future.Bind(m, client, Resize)}
```

**Application code** — knows only the bound task:

```go
type Gallery struct {
    resize *future.Func[ResizeArgs, Thumbnail]
}

func (g *Gallery) Thumbnail(ctx context.Context, id string) (Thumbnail, error) {
    return g.resize.Call(ctx, ResizeArgs{ImageID: id}) // enqueue, wait, delete the job
}

f, err := g.resize.Enqueue(ctx, args)                        // *Future[Thumbnail], wait later
f, err := g.resize.With(&core.InsertOpts{Queue: "images"}).Enqueue(ctx, args)
thumb, err := f.Await(ctx)        // blocks until completed, discarded, or cancelled
thumb, done, err := f.TryGet(ctx) // one non-blocking check
later := g.resize.Of(f.ID())      // follow a job enqueued elsewhere
```

`Call` is for one-shot calls: after it returns a value, it deletes the job and
its result, since nobody else knows the job ID. Unique jobs (other callers may
share them) and failed jobs stay for [retention](#retention); set
`future.Config.KeepCalledJobs` to keep every job. Jobs from `Enqueue` stay
until retention removes them.

To enqueue inside a transaction, bind with `future.BindTx`; the result also
has `EnqueueTx(ctx, tx, args)`. Call `Await` only after the transaction
commits. If the transaction rolls back, the job never exists, and `Await`
returns `future.ErrNotFound` immediately instead of waiting.
Awaiting before the commit, or after the job was deleted, gives the same
error, because storage cannot tell these cases apart.

The handler can live in the same package as the calling code when
API and workers run in one binary; when they are separate binaries, keep the
contract in a shared package and the handler in the worker. The lower-level
`future.Enqueue[R]`, `EnqueueTx[R]`, `RegisterWorker`, and `Of[R]` remain
available.

`Await` returns the handler value, or an error you can classify with
`errors.Is`: `future.ErrDiscarded` and `future.ErrCancelled` (both carry a
`*future.JobError` with the last handler error), `future.ErrNoResult` for a job
completed by a plain worker, `future.ErrResultLost` for a completed job whose
stored value disappeared without being deleted (Redis eviction), and `future.ErrNotFound` (also matches
`driver.ErrNotFound`) for a job that does not exist. Use
`EnqueueTx` the same way, and call `Await` only after the transaction commits.

Futures work with every driver. Job state is read through the portable
`JobGetByID`, and every built-in driver implements `driver.JobResultStore`, so
results live next to the jobs: a `goncordia_job_results` table (SQL, Cassandra,
ClickHouse, DynamoDB — run `Migrate` after upgrading), collection (MongoDB,
Firestore), or key (Redis). Deleting a job deletes its result. Set
`future.Config.Store` to keep results elsewhere, for example jobs in Postgres
and results in your own Redis-backed `JobResultStore`. When producer
and worker pool share a `Manager` in one process, `Await` wakes immediately.
Across processes it polls every `PollInterval` on the injected clock. Delivery
stays at-least-once: the last stored value wins if a handler runs twice.

Runnable examples: [`future/example_test.go`](future/example_test.go) runs the
whole flow on the in-memory driver with a `clock.Manual`, and
[`driver/pgxv5/example_future_test.go`](driver/pgxv5/example_future_test.go)
enqueues with `BindTx` inside a Postgres transaction and awaits the result.

### Versioned payloads

Version 1 remains plain legacy JSON. A type may declare a newer version and the
worker registers each adjacent upcast step:

```go
func (SendEmailArgs) PayloadVersion() int { return 2 }

core.RegisterWorker(registry, emailWorker, core.WorkerOpts{
    PayloadVersion: 2,
    Upcasters: map[int]core.PayloadUpcaster{
        1: func(old json.RawMessage) (json.RawMessage, error) {
            // Decode v1 and return v2 JSON.
            return upgradeEmailV1ToV2(old)
        },
    },
})
```

Malformed payloads, future versions, and missing/failed upcasters are permanent
decode failures and go directly to `discarded`; they do not consume the retry
schedule. `InsertOpts.PayloadVersion` can override the type-provided version.

---

## Admin dashboard, health, and metrics

```go
import "github.com/kirimatt/goncordia/v2/admin"

handler := admin.New(d,
    admin.WithReadOnly(false),
    admin.WithAuthorizer(func(r *http.Request, operation admin.Operation) error {
        if !validSession(r) {
            return admin.ErrUnauthenticated
        }
        if operation == admin.OperationMutate && !canOperateJobs(r) {
            return errors.New("forbidden")
        }
        return nil
    }),
)
http.Handle("/jobs/", http.StripPrefix("/jobs", handler))
```

The handler exposes the embedded dashboard, `/healthz`, `/readyz`, `/metrics`,
and JSON routes under `/api`. It supports job filtering, cancel/delete/retry/
reschedule, queue pause/resume, and per-state queue counts. Redis uses a migrated
created-at index and DynamoDB uses its queue/state GSI for scoped reads. Unscoped
DynamoDB reads and Cassandra/Firestore administrative paths still scan records
and are intended for moderate operational use rather than high-frequency scraping.

The default JSON representation removes job arguments, unique keys, and panic
stack traces. Use `admin.WithJobRedactor` only when an application has a safe,
explicit policy for exposing or replacing those fields. `admin.WithReadOnly(true)`
disables every mutation while retaining inspection and metrics. The authorization
hook receives separate dashboard, read, mutate, metrics, and health operations;
return `admin.ErrUnauthenticated` for HTTP 401 and any other error for HTTP 403.

`/healthz` is a process liveness probe and does not touch storage. `/readyz`
checks that the backing driver can answer a query and returns HTTP 503 when it
cannot. Metrics are buffered until all queue statistics have been collected, so
a collection failure returns 503 without a misleading partial Prometheus body.

To serve futures metrics from the same endpoint, aggregate them with
`future.NewMetrics` and pass it to `admin.WithMetrics` (any value with
`WritePrometheus(io.Writer) error` works):

```go
futureMetrics := future.NewMetrics(nil) // or the clock.Manual used in tests
m, err := future.New(d, future.Config{
    Observer: future.Observers(futureMetrics, otelgoncordia.NewFutureInstrumentation()),
})
handler := admin.New(d, admin.WithMetrics(futureMetrics))
```

| Metric | Type | Labels |
|---|---|---|
| `goncordia_future_awaits_in_flight` | gauge | — |
| `goncordia_future_await_duration_seconds` | histogram | `kind`, `outcome` |
| `goncordia_future_await_polls_total` | counter | `kind` |
| `goncordia_future_await_wakeups_total` | counter | `kind` |
| `goncordia_future_store_duration_seconds` | histogram | `kind`, `status` |
| `goncordia_future_result_size_bytes` | histogram | `kind` |

These values describe the process that runs the `Manager`: awaits are counted
where producers wait, stores where workers run. Expose the admin handler in
each instance and let Prometheus aggregate. Queue gauges, by contrast, come
from storage and are the same in every instance.
The embedded dashboard serves script and style assets separately under a strict
Content Security Policy.

Every mutation requires `X-Goncordia-Confirm` to exactly match the action name
(`pause`, `resume`, `cancel`, `delete`, `retry`, or `reschedule`). This is an
additional guard against accidental requests, not a substitute for authorization:

```text
POST /jobs/api/jobs/01J.../delete
X-Goncordia-Confirm: delete
```

`GET /api/jobs` and `GET /api/queues` return a page envelope:

```json
{"items": [], "next_cursor": "opaque-value", "has_more": true}
```

Pass `next_cursor` back as the `cursor` query parameter. Cursors are opaque and
versioned; callers must not parse or construct them. Job cursors preserve the
stable `created_at DESC, id DESC` order, including ties, and queue cursors use
queue-name order. Invalid cursors return HTTP 400. Driver errors map consistently:
not found to 404, conflict or stale claim to 409, and unsupported operations to
501. Applications can classify the same errors with `errors.Is` and
`driver.ErrNotFound`, `driver.ErrConflict`, `driver.ErrStaleClaim`,
`driver.ErrUnsupported`, or `driver.ErrInvalidCursor`.

---

## Retention, bulk actions, and dead letters

The portable maintenance service works with every built-in driver and uses the
same injected-clock model as clients, workers, and schedulers:

```go
maintenance := goncordia.NewMaintenance(d, goncordia.MaintenanceConfig{
    Clock: appClock,
})

cancelled, err := maintenance.BulkCancel(ctx, jobIDs)
retried, err := maintenance.BulkRetry(ctx, jobIDs, time.Time{}) // now via Clock
deleted, err := maintenance.BulkDelete(ctx, jobIDs)

page, err := maintenance.DeadLetterList(ctx, driver.JobListParams{Limit: 100})
replayed, err := maintenance.DeadLetterReplay(ctx, jobIDs, time.Time{})
```

Bulk operations preserve partial progress in `BulkResult`; their returned error
joins per-job failures, so `errors.Is` still recognizes typed driver errors.
Dead-letter replay first verifies that each job is still discarded.

### Retention

Every worker pool prunes old jobs by default, on every driver. Pools share a
leader lease, so only one instance prunes at a time, and another takes over
if it stops. The default `goncordia.DefaultRetentionPolicy` keeps:

| What | Kept for |
|---|---|
| completed jobs | 24 hours |
| cancelled jobs | 24 hours |
| discarded jobs (dead letters) | 7 days |
| future results of completed jobs | 1 hour |

Override any field in `WorkerConfig`; zero fields keep the default, and
`goncordia.KeepForever` turns a state off. A negative `RetentionInterval`
disables retention in that pool:

```go
wp := goncordia.NewWorkerPool(d, registry, goncordia.WorkerConfig{
    Retention: goncordia.RetentionPolicy{
        Completed: 7 * 24 * time.Hour,
        Discarded: goncordia.KeepForever,
    },
    RetentionInterval: 10 * time.Minute, // default 5 minutes
})
```

Futures results expire earlier than the jobs. Storage cannot know whether
some process will still call `Await` (waiters live in other processes'
memory, and `future.Of` can follow a job later), so results expire by age, not
by waiter count; after that, `Await` returns `future.ErrNoResult`. `Func.Call`
does not wait for retention: its job ID never leaves the call, so it deletes
the job and result as soon as it returns a value (see
[Futures](#futures-waiting-for-a-jobs-result)). `Manager.Forget` drops a result
you have read.

Without a worker pool, for example in a separate maintenance process, run the
same loop yourself, or call `Prune` once:

```go
go maintenance.RunRetention(ctx, goncordia.RetentionRunConfig{
    Policy:   goncordia.DefaultRetentionPolicy,
    Interval: 10 * time.Minute,
    OnPrune: func(r goncordia.PruneResult, err error) {
        slog.Info("retention", "deleted", r.Deleted, "results", r.ResultsDeleted, "err", err)
    },
})

result, err := maintenance.Prune(ctx, goncordia.RetentionPolicy{
    Completed: 30 * 24 * time.Hour,
    Results:   time.Hour,
})
```

Zero durations in `Prune` and `RunRetention` skip that state; negative ones
other than `KeepForever` are rejected.

How a pass finds expired jobs depends on the driver:

| Driver | How retention finds expired jobs |
|---|---|
| pgxv5, stdlib (Postgres, MySQL, SQLite), gorm, bun, MongoDB, Redis | index on state and finalization time, batched deletes (`driver.JobPruner`) |
| DynamoDB | sparse GSI `gsi_retention` on terminal jobs, sharded 16 ways; created by `Migrate` |
| Firestore | composite index `state ASC, finalized_at ASC` on `goncordia_jobs` (create it yourself, like the fetch index); results use the automatic `updated_at` index |
| Cassandra | lookup tables `goncordia_jobs_finalized` and `goncordia_results_written`, read from a stored watermark so deleted rows' tombstones are not rescanned |
| ClickHouse | data-skipping indexes on `state`, `finalized_at`, `id`, and result `updated_at`; expired rows are removed physically with lightweight `DELETE`, including rows that `JobDelete` only marked deleted |
| memory | scans in process memory |

On SQL and MongoDB, `Migrate` creates the retention indexes
(`idx_goncordia_jobs_finalized`, `idx_goncordia_job_results_updated`). Building
an index on a large Postgres table blocks writes to it while the index is
built. To avoid that, create the indexes yourself before upgrading; `Migrate`
then skips them:

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_goncordia_jobs_finalized ON goncordia_jobs (state, finalized_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_goncordia_job_results_updated ON goncordia_job_results (updated_at);
```

#### Retention metrics

`goncordia.NewRetentionMetrics()` counts passes and deletions. Use it as the
pool's observer and serve it from the admin `/metrics` endpoint:

```go
retention := goncordia.NewRetentionMetrics()
wp := goncordia.NewWorkerPool(d, registry, goncordia.WorkerConfig{
    Observer: goncordia.WorkerObservers(futureManager, retention),
})
handler := admin.New(d, admin.WithMetrics(futureMetrics, retention))
```

| Metric | Type | Labels |
|---|---|---|
| `goncordia_retention_passes_total` | counter | `status` (`ok`, `error`) |
| `goncordia_retention_jobs_deleted_total` | counter | — |
| `goncordia_retention_results_deleted_total` | counter | — |
| `goncordia_retention_last_success_timestamp_seconds` | gauge | — |
| `goncordia_retention_last_pass_duration_seconds` | gauge | — |

Only the instance holding the lease runs passes, so sum across instances.
Alert on `time() - max(goncordia_retention_last_success_timestamp_seconds)`
growing past a few intervals. `otelgoncordia.NewInstrumentation` records the
same data as `goncordia.retention.passes`, `goncordia.retention.deleted`, and
`goncordia.retention.duration`. A custom `WorkerObserver` receives passes by
implementing `goncordia.RetentionObserver`.

---

## Periodic / cron jobs

`CronScheduler` enqueues jobs on a schedule. Pair it with a `WorkerPool` that processes them.

```go
import "github.com/kirimatt/goncordia/v2/core"

cs := goncordia.NewCronScheduler(d, []goncordia.PeriodicJob{
    {
        ID:       "hourly-cleanup", // stable ID enables durable cursor + deduplication
        StartAt:  time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
        Schedule: core.Every(time.Hour),
        Args:     CleanupArgs{},
        CatchUp:  goncordia.CronCatchUpAll,
    },
    {
        Schedule: core.Every(24 * time.Hour),
        Args:     ReportArgs{},
        Opts:     &core.InsertOpts{Queue: "low-priority"},
    },
}, goncordia.CronConfig{
    TickInterval: time.Second, // how often to check for due jobs
    LeaderName:   "hourly-maintenance",
    LeaderTTL:    30 * time.Second,
    MaxCatchUp:   100,
})

go cs.Start(ctx)   // blocks; cancel ctx to stop
go wp.Start(ctx)   // worker pool processes the enqueued jobs
```

### Custom schedule

```go
// core.ScheduleFunc adapts any function to the Schedule interface.
sched := core.ScheduleFunc(func(last time.Time) time.Time {
    if last.IsZero() {
        return time.Time{} // run immediately on first tick
    }
    // Business-hours only: next run at 09:00 the following day
    next := last.Add(24 * time.Hour)
    next = time.Date(next.Year(), next.Month(), next.Day(), 9, 0, 0, 0, next.Location())
    return next
})
```

### Cron expressions and time zones

```go
newYork, _ := time.LoadLocation("America/New_York")
weekdayMorning, err := core.Cron("30 9 * * 1-5", newYork)

cs := goncordia.NewCronScheduler(d, []goncordia.PeriodicJob{
    {Schedule: weekdayMorning, Args: ReportArgs{}},
}, goncordia.CronConfig{})
```

`core.Cron` accepts standard five-field expressions and evaluates calendar
boundaries in the supplied location, including daylight-saving transitions.
Pass `nil` to use UTC. Invalid expressions return an error during setup, as do
expressions that never occur, such as `0 9 31 2 *`.

### Notes

- The scheduler fires each job on the **first tick** after `Start`, then respects the interval.
- A custom process-local schedule requests that first run by returning a zero time.
  After that run, a zero time means there is no next occurrence to enqueue.
  The scheduler reports that to `ErrorHandler` once and skips the job from then on.
- Because of that first run, a process-local job is enqueued on every process start.
  Give a rare schedule, such as a yearly or leap-day job, a stable `ID` and `StartAt`
  so it runs only on its calendar occurrences.
- A job with an empty `ID` uses that legacy process-local behavior. For durable
  scheduling, provide a stable `ID` and `StartAt`; the first occurrence is
  `Schedule.Next(StartAt)`.
- Durable cursors are persisted by the driver and advanced with compare-and-swap
  after enqueue. Each occurrence uses a permanent uniqueness key, so leader
  failover or a crash between enqueue and cursor advancement cannot duplicate it.
- `CronCatchUpAll` enqueues missed occurrences up to `MaxCatchUp` per tick,
  `CronCatchUpLatest` keeps only the latest, and `CronSkipMissed` drops old
  occurrences while still enqueueing an occurrence reached on the current tick.
- `CronScheduler` only *enqueues* — workers run via `WorkerPool`.
- Multiple scheduler instances are safe: only the current lease holder enqueues jobs.
- Scheduler shutdown releases leadership only when that scheduler instance still
  owns the lease; a stale instance cannot resign a newer leader.

---

## Retry policies

```go
// Exponential backoff: 1s, 2s, 4s, … capped at Max, with ±20% jitter
core.ExponentialRetry{Base: time.Second, Max: 24 * time.Hour, Jitter: 0.2}

// Tests can inject deterministic randomization:
core.ExponentialRetry{Base: time.Second, Jitter: 0.2, Random: func() float64 { return 0.5 }}

// Fixed delay
core.FixedRetry{Delay: 30 * time.Second}

// No retry — discard immediately
core.NoRetry{}

// Per-attempt directives returned by a worker
return core.Discard(err)                   // permanent failure
return core.RetryAfter(30*time.Second, err)
return core.RetryAt(nextWindow, err)

// Custom
import "github.com/kirimatt/goncordia/v2/clock"

type MyPolicy struct{}
func (MyPolicy) NextRetryAt(attempt int, err error, clk clock.Clock) time.Time {
    return clk.Now().Add(time.Duration(attempt) * time.Minute)
}
```

---

## Implementing a custom driver

Implement `driver.Driver[TTx]` where `TTx` is your transaction type:

```go
type MyDriver struct{}

func (d *MyDriver) Name() string                        { return "mydb" }
func (d *MyDriver) Capabilities() driver.Capabilities  { return driver.Capabilities{NativeTx: true} }
func (d *MyDriver) Executor() driver.Executor          { return &myExecutor{} }
func (d *MyDriver) UnwrapTx(tx MyTx) driver.ExecutorTx { return &myTxExecutor{tx: tx} }
func (d *MyDriver) Listener() driver.Listener          { return nil } // nil = polling fallback
func (d *MyDriver) Close() error                       { return nil }
```

See [`driver/driver.go`](driver/driver.go) for the full core interface and optional rescue/admin capabilities, and [`driver/memory/memory.go`](driver/memory/memory.go) for a reference implementation. Every `Executor` also implements `driver.JobResultStore` (`JobResultPut`, `JobResultGet`, `JobResultDelete`; `JobDelete` removes the result too), which `driver/drivertest.RunResults` verifies. Driver authors can reuse `driver/drivertest.Run` for the base contract and `driver/drivertest.RunScheduled` with an injected `clock.Manual` for scheduled-job conformance. The base contract includes opaque job/queue pagination, deterministic ordering, invalid-cursor classification, fencing, and typed stale-claim behavior.

---

## Benchmarks

```
cd bench && go test . -run '^$' -bench . -benchmem -benchtime=5s -timeout 90m
```

v2.10.0 drivers, Ryzen 5 5600X, WSL2, single process. Memory and SQLite run
in-process; every other backend runs in Docker on localhost (testcontainers;
DynamoDB Local and the Firestore emulator stand in for the cloud services).
Each benchmark starts from an empty backend. Loopback through WSL2 adds about
0.2 ms per round trip, so network-bound numbers are higher than on a native
Linux host.

**Enqueue — single job**

| Backend | per job | Notes |
|---|---|---|
| Memory | 1.5 µs | in-process mutex, no I/O |
| SQLite | 67 µs | WAL mode, single connection |
| Redis | 328 µs | one script call |
| Postgres (pgx v5) | 392 µs | INSERT |
| DynamoDB | 1.4 ms | PutItem + queue row |
| MongoDB | 1.6 ms | insertOne |
| Firestore | 2.3 ms | Create on the emulator |
| ClickHouse | 6.8 ms | INSERT, one new data part |
| Cassandra | 7.2 ms | lightweight transactions (Paxos) |

**EnqueueBatch(100) — 100 jobs per call**

| Backend | per batch | jobs/s |
|---|---|---|
| Memory | 0.13 ms | ~800 000 |
| Redis | 1.9 ms | ~54 000 |
| Postgres (pgx v5) | 2.0 ms | ~49 000 |
| MongoDB | 4.3 ms | ~23 000 |
| SQLite | 6.6 ms | ~15 000 |
| ClickHouse | 7.4 ms | ~13 500 |
| Cassandra | 19.9 ms | ~5 000 |
| DynamoDB | 28.0 ms | ~3 600 |
| Firestore | 47.4 ms | ~2 100 |

**FetchAndComplete — claim one job and complete it, one at a time**

| Backend | per job | Notes |
|---|---|---|
| SQLite | 0.23 ms | |
| Redis | 0.74 ms | claim and complete scripts |
| Memory | 0.94 ms | linear scan over b.N jobs |
| Postgres (pgx v5) | 1.0 ms | UPDATE … SKIP LOCKED + UPDATE |
| MongoDB | 6.1 ms | find + claim + complete |
| DynamoDB | 8.8 ms | GSI query + conditional updates |
| Cassandra | 19.5 ms | lightweight transactions per claim |
| ClickHouse | 27.1 ms | SELECT … FINAL + new row version |
| Firestore | 36.6 ms | query + transaction on the emulator |

**End-to-end — full WorkerPool, 1 000 jobs enqueued with `EnqueueMany` and processed**

| Backend | concurrency | jobs/s | Wake-up |
|---|---|---|---|
| Redis | c=4 | ~6 200 | Pub/Sub |
| Memory | c=10 | ~4 900 | in-process |
| SQLite | c=4 | ~4 700 | polling |
| Postgres (pgx v5) | c=4 | ~4 300 | LISTEN/NOTIFY |
| MongoDB | c=4 | ~870 | Change Streams |
| Cassandra | c=4 | ~655 | polling |
| DynamoDB | c=4 | ~430 | polling |
| ClickHouse | c=4 | ~310 | polling |
| Firestore | c=4 | ~230 | polling, emulator |

The end-to-end time includes enqueueing the 1 000 jobs. The pool polls every
5 ms; a backlog is fetched again as soon as slots free up, so the poll
interval matters only when the queue is empty. With 1 worker: Memory ~820,
SQLite ~2 100 jobs/s. For Postgres and Redis against river, asynq and
machinery under heavier load, see the comparison below.

> **History.** v2.8.0 made Postgres fetch from a partial index in fetch order, batched pgx inserts, claimed several jobs per query and batched completions (32 workers: ~880 → ~9 300 jobs/s on embedded Postgres 18). v2.9.0 kept fetching while a backlog lasts (with the default 1 s poll a backlog used to drain at ~40 jobs/s per process), freed the handler slot before the state write, batched `started_at` writes, and claimed batches in a few round trips on Redis, MongoDB, Cassandra, DynamoDB and Firestore. v2.10.0 stopped making the handler wait for `started_at`, made pgxv5 `EnqueueMany` one statement, made batch inserts single or parallel requests on MongoDB, DynamoDB, Cassandra and Firestore (100 jobs: 180 → 4 ms, 174 → 28 ms, 566 → 20 ms, 212 → 47 ms), and batched ClickHouse completions.

Cassandra's per-operation latency comes from lightweight-transaction consensus (Paxos, about three round trips per claim); batches hide it by running jobs in parallel. ClickHouse pays for `SELECT … FINAL` deduplication and a new row version per state change, which is why completions and start marks are written in batches. DynamoDB and Firestore costs are HTTP round trips, measured here against DynamoDB Local and the Firestore emulator; the emulators scan where the services use indexes, so the cloud services are faster per call but add network latency. These four backends fit workloads where horizontal scale matters more than per-job latency.

### Against river, asynq and machinery

`bench/compare` runs the same workloads against each library on the same
servers (Postgres 17 and Redis 7 in Docker, WSL2, Ryzen 5 5600X, all in one
run). Every library keeps its default settings; only the worker concurrency
is set. `-tuned` rows lower the fetch interval (river: `FetchCooldown` 1 ms,
`FetchPollInterval` 10 ms; asynq: `TaskCheckInterval` 10 ms). Drain runs
check that every job ran exactly once; none ran twice.

```
cd bench/compare
go run . -pg postgres://... -redis localhost:6379 -systems all
```

Postgres, jobs/s:

| | goncordia (pgxv5) | river | river-tuned |
|---|---|---|---|
| enqueue, one per call | 1,044 | 671 | 670 |
| enqueue, batches of 100 | 31,237 | 34,427 | 34,827 |
| drain 20,000 jobs, 10 workers | 5,801 | 99 | 4,726 |
| drain 20,000 jobs, 100 workers | 20,610 | 999 | 22,588 |
| idle pickup latency p50 / p99 | 2.8 / 6.0 ms | 100 / 991 ms | 15 / 20.5 ms |

Redis, jobs/s:

| | goncordia (redis) | asynq | asynq-tuned | machinery |
|---|---|---|---|---|
| enqueue, one per call | 3,232 | 3,669 | 3,548 | 1,910 |
| enqueue, batches of 100 | 61,826 | no batch API | no batch API | no batch API |
| drain 20,000 jobs, 10 workers | 11,450 | 3,040 | 3,050 | 2,263 |
| drain 20,000 jobs, 100 workers | 21,205 | 3,021 | 3,044 | 2,243 |
| idle pickup latency p50 / p99 | 0.7 / 1.1 ms | 1,036 / 1,495 ms | 11.1 / 16.4 ms | 1.6 / 2.4 ms |

With defaults, river's drain is bounded by `FetchCooldown` (100 ms between
fetches, at most one fetch's worth of free slots each time) and asynq's idle
latency by `TaskCheckInterval` (1 s). goncordia wakes on LISTEN/NOTIFY
(pgxv5) or Pub/Sub (Redis) and keeps fetching while a backlog lasts.


---

## Testing

`gontest` makes it easy to test workers and enqueue assertions without a real database.

```bash
go get github.com/kirimatt/goncordia/gontest/v2@v2.2.0
```

**Assert that business logic enqueues the right jobs:**

```go
func TestPlaceOrder_EnqueuesConfirmationEmail(t *testing.T) {
    ctx := context.Background()
    client, tracker := gontest.NewClient(t)

    _ = PlaceOrder(ctx, client, "order-123") // calls client.Enqueue internally

    jobs := gontest.RequireEnqueued[SendEmailArgs](t, tracker, 1)
    if jobs[0].Args.OrderID != "order-123" {
        t.Errorf("unexpected order ID: %s", jobs[0].Args.OrderID)
    }
}
```

`gontest.Jobs[T]` returns every enqueued job of kind T and an error for the
first payload that cannot be decoded.

**Unit-test a worker function without a database or pool:**

```go
func TestEmailWorker_SendsEmail(t *testing.T) {
    h := gontest.NewWorkerHelper[SendEmailArgs](emailWorker)
    if err := h.Work(ctx, SendEmailArgs{To: "user@example.com"}); err != nil {
        t.Fatal(err)
    }
}

// Or with a one-liner:
gontest.RequireWork(t, ctx, emailWorker, SendEmailArgs{To: "user@example.com"})
```

**Test scheduled jobs with a controllable clock:**

```go
clk := gontest.NewMockClock()
client, tracker := gontest.NewClientWithClock(t, clk)

client.Enqueue(ctx, ReminderArgs{UserID: "u1"}, &core.InsertOpts{
    RunAt: clk.Now().Add(24 * time.Hour),
})

// Job exists but is not yet available:
gontest.RequireEnqueued[ReminderArgs](t, tracker, 1)

// Advance past the scheduled time:
clk.Advance(25 * time.Hour)
// now start the pool — the job will be picked up immediately
```

**Drive the in-memory driver directly** — no database, no Docker, deterministic time:

```go
import (
    "github.com/kirimatt/goncordia/v2/clock"
    "github.com/kirimatt/goncordia/v2/driver/memory"
)

clk := clock.NewManual(time.Now())
d   := memory.New(memory.WithClock(clk))

client := goncordia.NewClient[memory.NoTx](d, goncordia.ClientConfig{Clock: clk})
wp     := goncordia.NewWorkerPool[memory.NoTx](d, registry, goncordia.WorkerConfig{Clock: clk})

go wp.Start(ctx)
clk.Advance(time.Hour)  // trigger scheduled jobs instantly

jobs := d.AllJobs()  // inspect state without a real database
```

**Run an end-to-end flow in memory:**

```go
registry := core.NewRegistry()
core.RegisterWorker(registry, emailWorker, core.WorkerOpts{})

client, tracker := gontest.NewClient(t)
pool := tracker.NewWorkerPool(registry, goncordia.WorkerConfig{
    Queues: []string{"default"}, Concurrency: 2,
})

runCtx, cancel := context.WithCancel(ctx)
defer cancel()
go pool.Start(runCtx)
// enqueue and wait for processed.Load() >= 1 ...
_ = pool.Shutdown(context.Background())
```

---

## Observability (OpenTelemetry)

```bash
go get github.com/kirimatt/goncordia/otel/v2@v2.7.0
```

```go
import otelgoncordia "github.com/kirimatt/goncordia/otel/v2"

instrumentation := otelgoncordia.NewInstrumentation(
    otelgoncordia.WithTracerProvider(tp),
    otelgoncordia.WithMeterProvider(mp),
    otelgoncordia.WithClock(clk),
)

client := pgxdriver.NewClient(d, goncordia.ClientConfig{
    Observer: instrumentation,
})

wp := pgxdriver.NewWorkerPool(d, registry, goncordia.WorkerConfig{
    Queues:      []string{"default"},
    Concurrency: 10,
    Observer:    instrumentation,
    Middleware: []goncordia.JobMiddleware{
        otelgoncordia.NewMiddleware(
            // optional — defaults to otel.GetTracerProvider() / otel.GetMeterProvider()
            otelgoncordia.WithTracerProvider(tp),
            otelgoncordia.WithMeterProvider(mp),
            otelgoncordia.WithClock(clk), // optional; use the same Manual clock in tests
        ),
    },
})
```

The instrumentation produces:

- **Span** `goncordia.enqueue` with driver, batch, queue/kind, and outcome attributes
- **Span** `goncordia.process` with job, worker, and pipeline attributes
- **Histogram** `goncordia.enqueue.duration` (seconds) — storage latency by driver/status
- **Histogram** `goncordia.job.duration` (seconds) — labelled by kind, queue, status
- **Histogram** `goncordia.job.queue_time` (seconds) — time from eligibility
  (`max(created_at, run_at)`) to handler start; scheduled waiting is excluded
- **Histogram** `goncordia.job.schedule_lag` (seconds) — scheduled `run_at` to claim
- **Histogram** `goncordia.job.claim_wait` (seconds) — claim to handler start
- **Histogram** `goncordia.job.rate_limit_wait` (seconds) — local/global policy delay
- **Counter** `goncordia.job.started` — handler starts by kind and queue
- **Counter** `goncordia.job.finished` — selected durable outcomes
- **Counter** `goncordia.job.heartbeat.count` — heartbeat outcomes (`ok`/`stale`/`error`)
- **Counter** `goncordia.job.lease_rescued` — expired claims returned to queues
- **Counter** `goncordia.retention.passes` — retention passes by `status`
- **Counter** `goncordia.retention.deleted` — jobs and results deleted, by `what` (`jobs`/`results`)
- **Histogram** `goncordia.retention.duration` (seconds) — retention pass duration by `status`
- **Counter** `goncordia.job.count` — labelled by kind, queue, status (`ok` / `error`)

Panics are recovered, converted to errors, recorded on the span, and persisted
with their stack trace in `driver.AttemptError.Trace` before retry/discard. The
worker pool always stays alive.

### One trace from request to worker

Set `ContextTags` on the client and the job carries the W3C trace context of
its enqueue span (as `traceparent=...` and `tracestate=...` tags). The
middleware continues that trace, so the request that enqueued the job, the
`goncordia.enqueue` span and every `goncordia.process` attempt share one trace
ID, on every backend and without a schema change:

```go
client := pgxdriver.NewClient(d, goncordia.ClientConfig{
    Observer:    instrumentation,
    ContextTags: otelgoncordia.TraceContextTags,
})
```

The admin API and the [MCP server](https://goncordia.docs7.io/mcp) show the tags; `get_job` in the MCP
server returns the `trace_id` directly. `otelgoncordia.ExtractTraceContext`
reads the context back from a job's tags in your own code.

### Futures

`NewFutureInstrumentation` implements `future.Observer`:

```go
m, err := future.New(d, future.Config{
    Observer: otelgoncordia.NewFutureInstrumentation(
        otelgoncordia.WithTracerProvider(tp), otelgoncordia.WithMeterProvider(mp),
    ),
})
```

| Signal | Name | Attributes |
|---|---|---|
| span | `goncordia.future.await` | job id, kind, queue, state, outcome, polls, wakeups, result bytes |
| span | `goncordia.future.store` | job id, kind, queue, attempt, result bytes; child of `goncordia.process` |
| histogram (s) | `goncordia.future.await.duration` | kind, outcome, blocking |
| counter | `goncordia.future.await.polls` | kind |
| counter | `goncordia.future.await.wakeups` | kind |
| histogram (By) | `goncordia.future.result.size` | kind |
| histogram (s) | `goncordia.future.store.duration` | kind, status |

Combine it with the Prometheus-text `future.Metrics` through
`future.Observers` to serve the same signals from the admin `/metrics`
endpoint (see [Admin dashboard](#admin-dashboard-health-and-metrics)).

Outcomes are `completed`, `discarded`, `cancelled`, `no_result`, `not_found`,
`pending` (TryGet only), `abandoned` (caller context ended), and `error`.
Few wakeups relative to polls mean producers and workers run in different
processes, and await latency is bounded by `PollInterval`.

### Custom observers

`WorkerConfig.Observer` receives every worker lifecycle event: claim, handler
start and finish, rate-limit wait, heartbeat, and rescue. Embed
`goncordia.NopWorkerObserver` to handle only the events you need, and combine
observers with `goncordia.WorkerObservers`:

```go
type slowJobs struct{ goncordia.NopWorkerObserver }

func (slowJobs) JobFinished(ctx context.Context, e goncordia.JobFinishedEvent) {
    if e.FinishedAt.Sub(e.StartedAt) > time.Minute {
        slog.WarnContext(ctx, "slow job", "kind", e.Job.Kind, "id", e.Job.ID)
    }
}

Observer: goncordia.WorkerObservers(instrumentation, futures, slowJobs{}),
```

You can also add your own middleware for logging or custom metrics:

```go
func loggingMiddleware(ctx context.Context, job *core.RawJob, next func(context.Context, *core.RawJob) error) error {
    slog.InfoContext(ctx, "job started", "kind", job.Kind, "id", job.ID)
    err := next(ctx, job)
    slog.InfoContext(ctx, "job finished", "kind", job.Kind, "err", err)
    return err
}

goncordia.WorkerConfig{
    Middleware: []goncordia.JobMiddleware{
        otelgoncordia.NewMiddleware(),
        loggingMiddleware,
    },
}
```

---

## Project layout

```
goncordia/
├── client.go              # Client[TTx] — Enqueue, EnqueueTx, Cancel
├── worker.go              # WorkerPool[TTx] — Start, Shutdown, queue policies, middleware
├── cron.go                # CronScheduler[TTx] — periodic/cron job scheduling
├── admin/                 # dashboard, JSON API, probes, Prometheus metrics
├── clock/                 # injectable Real and Manual clocks
├── core/
│   ├── job.go             # JobArgs, Worker, InsertOpts, WorkerOpts
│   ├── registry.go        # type-erased worker dispatch
│   ├── retry.go           # RetryPolicy, ExponentialRetry, FixedRetry, NoRetry
│   └── schedule.go        # Schedule interface, Every, ScheduleFunc
├── driver/
│   ├── driver.go          # Driver[TTx], Executor, ExecutorTx, Listener interfaces
│   ├── memory/            # in-memory (no persistence; for tests)
│   ├── pgxv5/             # PostgreSQL via pgx v5 (LISTEN/NOTIFY, lease leadership)
│   ├── stdlib/            # PostgreSQL + MySQL + SQLite via database/sql
│   ├── gorm/              # gorm adapter (wraps stdlib)
│   ├── bun/               # bun adapter (wraps stdlib)
│   ├── mongodbv2/         # MongoDB 4.0+ replica set (mongo-driver v2)
│   ├── mongodb/           # same, on the deprecated mongo-driver v1
│   ├── redis/             # Redis (at-least-once; Pub/Sub notifications)
│   ├── cassandra/         # Cassandra 3.11+ / ScyllaDB (LWT claiming; at-least-once)
│   ├── clickhouse/        # ClickHouse 23+ (ReplacingMergeTree; at-least-once)
│   ├── dynamodb/          # Amazon DynamoDB (conditional writes; at-least-once)
│   ├── firestore/         # Cloud Firestore (RunTransaction; ACID inserts)
│   └── integration/       # driver tests against real databases (separate module, not released)
├── future/                # Future[R]: enqueue a job and Await its handler's value
├── gontest/               # test helpers (Tracker, WorkerHelper, MockClock)
└── otel/                  # OpenTelemetry middleware, worker and future instrumentation
```

---

## Transaction guarantees by backend

| Backend | Guarantee | Mechanism |
|---|---|---|
| Postgres / MySQL / SQLite | Atomic with business tx | Same DB connection, same `BEGIN`/`COMMIT` |
| gorm / bun | Atomic with business tx | Extracts underlying `*sql.Tx` |
| MongoDB | Atomic with business tx | Multi-document transaction on replica set |
| Redis | **None** — at-least-once | Pub/Sub + idempotent workers |
| Cassandra | **None** — at-least-once | LWT for claiming; no cross-statement tx |
| ClickHouse | **None** — at-least-once | ReplacingMergeTree + FINAL; no transactions |
| DynamoDB | **None** — at-least-once | Conditional writes; no cross-table tx |
| Firestore | Atomic with business tx | `RunTransaction` + `EnqueueTx` |
| In-memory | Atomic (in-process) | Single mutex |

---

## Community and security

- Using goncordia? Add yourself to [ADOPTERS.md](ADOPTERS.md) with a pull
  request or the [adopter form](https://github.com/kirimatt/goncordia/issues/new?template=adopter.yml).
- Read [CONTRIBUTING.md](CONTRIBUTING.md) before opening an issue or pull request.
- Follow the [Code of Conduct](CODE_OF_CONDUCT.md) in all project spaces.
- Report vulnerabilities privately according to [SECURITY.md](SECURITY.md).
- Goncordia is available under the [MIT License](LICENSE).
