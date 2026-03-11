# Design: EVM Event Log Indexer

An EVM event log indexer that fetches blockchain logs via RPC and stores them in PostgreSQL. The key constraint: PostgreSQL is the only infrastructure dependency — it serves as data store, work queue, coordination layer, and leader election mechanism. Workers scale horizontally by dynamically claiming blocks through row-level locking.

## How Work Coordination Works

Each worker process runs four goroutines (`pkg/worker/worker.go:107-111`):

1. **Seeder** — polls the chain head and inserts new `block_tasks` rows
2. **Claimer** — claims and processes blocks via SKIP LOCKED
3. **Recovery** — resets stale claims from crashed workers
4. **Heartbeat** — reports liveness to `worker_heartbeats`

### Block Seeding

The seeder (`pkg/worker/seeder.go`) polls the chain head on a configurable interval and inserts pending `block_tasks` rows using `generate_series`. Leader election is implicit: the seeder locks the `indexer_meta` row with `FOR UPDATE NOWAIT`. Only one worker wins per cycle — losers get PostgreSQL error 55P03 and silently skip. This avoids a separate leader election system entirely.

Batch size is capped (`maxSeedBatch`) to avoid huge INSERTs when a worker starts far behind the chain head. The `ON CONFLICT DO NOTHING` on the insert makes seeding idempotent.

### Block Claiming

The claimer (`pkg/worker/claimer.go`) is the core coordination mechanism, operating in two phases:

**Phase 1 (CLAIM):** A transaction SELECTs pending/failed blocks with `FOR UPDATE SKIP LOCKED`, marks them as `claimed` with the worker's ID, then COMMITs. The commit happens before processing to release row locks quickly — other workers can immediately claim other blocks.

**Phase 2 (PROCESS):** Blocks are processed concurrently (bounded by `concurrency` semaphore). Each block's logs are fetched via RPC and batch-inserted with `ON CONFLICT DO NOTHING`. The final `UPDATE ... SET status = 'done'` includes a `WHERE worker_id = $2` guard to handle the lease-timeout race.

Workers don't partition the block space or use round-robin. They dynamically pull the next available batch on demand — faster workers naturally process more blocks.

### Exponential Backoff

When no blocks are available, the claimer backs off exponentially (1s → 2s → 4s → ... → 30s cap) with ±25% jitter. Backoff resets immediately when work becomes available.

## Crash Recovery & Failure Handling

### Lease-Based Recovery

The recovery goroutine (`pkg/worker/recovery.go`) periodically scans for blocks stuck in `claimed` status longer than `StaleTimeout` (default: 2 minutes). It resets them to `pending` with `worker_id = NULL`, making them available for other workers. The timeout must exceed expected processing time to avoid resetting in-flight work.

### The worker_id Guard

When the claimer marks a block as `done` (`claimer.go:246-249`), the `WHERE worker_id = $2` condition handles a subtle race: if recovery resets a block while it's being processed (lease expired), another worker may have already re-claimed it. The original worker's UPDATE affects 0 rows, and it logs a warning instead of corrupting the new owner's state.

### MaxRetries and attempt_count

Each claim increments `attempt_count`. Blocks exceeding `MaxRetries` (default: 3) are excluded from the claim query (`WHERE attempt_count < $2`), preventing infinite retry loops on permanently failing blocks.

### Heartbeat Failure Detection

The heartbeat goroutine (`worker.go:118-148`) updates `worker_heartbeats` on a configurable interval. After 3 consecutive heartbeat failures, the worker calls `logger.Fatal()` to trigger shutdown — the assumption is that database connectivity is lost and continued operation would be harmful.

### Gap and Overlap Prevention

- **No gaps:** `generate_series` in the seeder inserts every block number from `highest_seeded_block + 1` to the target. Combined with `ON CONFLICT DO NOTHING`, this guarantees contiguous coverage.
- **No overlaps:** `FOR UPDATE SKIP LOCKED` provides mutual exclusion at the row level. Two workers cannot claim the same block.

## Data Model & Storage

### Why Only PostgreSQL

PostgreSQL replaces three separate systems:
- **Work queue:** `SKIP LOCKED` replaces a message broker (Kafka, RabbitMQ, Redis)
- **Leader election:** `FOR UPDATE NOWAIT` replaces a distributed lock (etcd, Consul, ZooKeeper)
- **State store:** Tables replace any external state management

One dependency means one failure mode, one backup strategy, one operational runbook.

### Schema

- **`block_tasks`** — coordination table tracking each block's processing lifecycle (pending → claimed → done/failed). Partial indexes on `status IN ('pending', 'failed')` keep coordination queries fast even with millions of rows.
- **`event_logs`** — storage table with composite PK `(block_number, log_index)`, which is EVM-guaranteed unique. All hash/address columns use BYTEA for ~45% space savings over hex TEXT.
- **`indexer_meta`** — key-value table holding `highest_seeded_block`. The single row serves as the seeder's distributed lock target.
- **`worker_heartbeats`** — liveness tracking per worker, used by the API's `/status` endpoint to report active worker count.

### Storage Decisions

- **BYTEA over TEXT:** EVM hashes are 32 bytes, addresses are 20 bytes. Hex encoding doubles size and adds a `0x` prefix. BYTEA stores raw bytes with ~45% savings. The API layer handles hex encoding on output (`pkg/api/handler.go:122-130`).
- **Natural PK:** `(block_number, log_index)` is guaranteed unique by the EVM. This enables `ON CONFLICT DO NOTHING` for idempotent writes without needing a separate uniqueness constraint.
- **Partial indexes:** Coordination queries only touch blocks in `pending` or `failed` status — typically ~200 rows out of millions. Partial indexes (`WHERE status IN (...)`) are tiny and fast, but predicates must match query conditions exactly.

## Correctness Under Concurrency

### Race Condition Analysis

**Two workers claim the same block:** Impossible. `FOR UPDATE SKIP LOCKED` means the second worker's SELECT skips any row locked by the first. They never see the same row.

**Recovery resets a block being processed:** Possible when processing exceeds `StaleTimeout`. The `worker_id` guard on the final UPDATE (`claimer.go:248`) ensures the original worker detects the lost lease (0 rows affected) and logs a warning. The block gets re-processed by another worker — wasteful but correct, because writes are idempotent.

**Two seeders run simultaneously:** Impossible within a single cycle. `FOR UPDATE NOWAIT` on the `indexer_meta` row means exactly one wins; losers get error 55P03 and skip. Across cycles, the `ON CONFLICT DO NOTHING` on block insertion makes concurrent seeding safe even if timing overlaps.

### Idempotency

Every write path uses `ON CONFLICT DO NOTHING`:
- Block seeding: `INSERT INTO block_tasks ... ON CONFLICT DO NOTHING`
- Log insertion: `INSERT INTO event_logs ... ON CONFLICT (block_number, log_index) DO NOTHING`
- Heartbeat registration: `ON CONFLICT (worker_id) DO UPDATE`
- Metadata seeding: `ON CONFLICT (key) DO NOTHING`

### At-Least-Once Semantics

The system provides at-least-once delivery, not exactly-once. A block may be processed twice if recovery resets it while in-flight. This is acceptable because:
1. Duplicate RPC calls are wasted work but harmless
2. Duplicate log inserts are absorbed by `ON CONFLICT DO NOTHING`
3. The final state is always correct

Exactly-once would require distributed transactions or a more complex protocol with no practical benefit here.

## Operational Awareness

### Structured Logging

All components use zerolog with component-tagged loggers (`pkg/worker/claimer.go:53`, `seeder.go:37`, `recovery.go:35`). Output is structured JSON, suitable for log aggregation. Key events logged:
- Block claims and completions (DEBUG level)
- Seeded block ranges (INFO)
- Recovered stale claims (WARN)
- All errors with context (ERROR)

### Health Checks

- **`GET /health`** (`pkg/api/handler.go:186-192`): Pings PostgreSQL, returns 503 if unreachable
- **Docker healthcheck** (`cmd/api/main.go:21-31`): The API binary accepts `-health-check` flag to self-check
- **Worker heartbeats:** `worker_heartbeats` table tracks per-worker liveness; `/api/v1/status` reports active worker count

### Graceful Shutdown

Both the worker (`cmd/worker/main.go:73-79`) and API server (`cmd/api/main.go:69-77`) handle SIGTERM/SIGINT:
- Worker: cancels context, `WaitGroup` drains all goroutines, in-flight blocks complete before exit
- API: `http.Server.Shutdown()` with 10-second timeout drains active connections

## Code Structure & Testability

### Package Layout

```
cmd/worker/main.go    — worker entrypoint (env config, signal handling)
cmd/api/main.go       — API entrypoint (health-check mode, HTTP server)
pkg/worker/           — claimer, seeder, recovery, worker orchestration
pkg/api/              — HTTP handler, router, middleware
pkg/rpc/              — EVM RPC client interface + implementation
pkg/db/               — connection pool, migrations, metadata seeding
pkg/model/            — shared types
internal/testutil/    — test helpers (mock RPC, test database)
```

### Testing Strategy

- **`rpc.Client` interface** (`pkg/rpc/client.go:15-19`): Enables mock injection. Tests use `testutil.MockRPCClient` instead of hitting a real node.
- **testcontainers** (`internal/testutil/db.go`): Integration tests spin up real PostgreSQL in Docker. Tests run against actual SQL, not mocked queries.
- **`-short` flag:** Unit tests (no Docker) run with `go test -short`. Integration tests are skipped.
- **Claimer unit tests** (`pkg/worker/claimer_test.go`): Test the claim loop, concurrent processing, and failure paths with mock RPC.
- **Handler tests** (`pkg/api/handler_test.go`, `handler_unit_test.go`): Integration and unit tests for API endpoints.

## Good Enough vs. More Time

### What's here
- SKIP LOCKED coordination with no external dependencies
- Idempotent writes on every path
- Lease-based crash recovery with configurable timeouts
- Structured JSON logging with component tags
- Graceful shutdown with in-flight work drainage
- Integration tests against real PostgreSQL
- Health checks for both worker and API

### What production needs
- **Prometheus metrics:** Block processing rate, claim latency, error counts, queue depth
- **Chain reorg handling:** Detect reorgs via parent hash validation, re-index affected blocks
- **Table partitioning:** `PARTITION BY RANGE (block_number)` on `event_logs` for efficient pruning
- **OpenAPI spec:** Formal API documentation with request/response schemas
- **Rate limiting:** Per-IP or per-key limits on the API server
- **ABI decoding:** Event type registry to decode raw topics/data into typed fields
