# EVM Event Log Indexer

A horizontally-scalable system that indexes EVM event logs from a blockchain and serves them via a query API.

## Architecture

```mermaid
graph LR
    EVM[EVM RPC Node]

    subgraph Docker Compose
        W0[Worker 0]
        W1[Worker 1]
        WN[Worker N...]
        PG[(PostgreSQL)]
        API[API Server]
    end

    EVM -->|eth_getLogs| W0
    EVM -->|eth_getLogs| W1
    EVM -->|eth_getLogs| WN
    W0 -->|SKIP LOCKED<br/>claim + insert| PG
    W1 -->|SKIP LOCKED<br/>claim + insert| PG
    WN -->|SKIP LOCKED<br/>claim + insert| PG
    PG -->|query| API
    API -->|JSON| Client[Client]
```

- **Work Coordination:** Workers coordinate via `SELECT ... FOR UPDATE SKIP LOCKED`. No message broker. Dynamic claiming — workers pull next available batch on-demand. Two-phase: claim (short tx, releases locks fast) then process (concurrent RPC + batch insert). Leader election for seeding via `FOR UPDATE NOWAIT`.
- **Correctness Guarantees:** No duplicate blocks (SKIP LOCKED), no duplicate logs (ON CONFLICT DO NOTHING on PK), no gaps (generate_series seeding), crash recovery (lease timeout resets stale claims), at-least-once with idempotent writes.

See [docs/DESIGN.md](docs/DESIGN.md) for the full design deep-dive.

## Data Model

```mermaid
erDiagram
    block_tasks {
        BIGINT block_number PK
        TEXT status
        TEXT worker_id
        TIMESTAMPTZ claimed_at
        TIMESTAMPTZ completed_at
        SMALLINT attempt_count
        TEXT error_message
    }
    event_logs {
        BIGINT block_number PK
        INTEGER log_index PK
        BYTEA transaction_hash
        INTEGER transaction_index
        BYTEA contract_address
        BYTEA topic0
        BYTEA topic1
        BYTEA topic2
        BYTEA topic3
        BYTEA data
        BYTEA block_hash
        BOOLEAN removed
    }
    indexer_meta {
        TEXT key PK
        TEXT value
    }
    worker_heartbeats {
        TEXT worker_id PK
        TIMESTAMPTZ last_heartbeat
        BIGINT blocks_done
        TIMESTAMPTZ started_at
    }

    block_tasks ||--o{ event_logs : "block_number"
```

- **block_tasks** — coordination: tracks each block's lifecycle (pending → claimed → done/failed). Partial indexes on claimable/stale rows.
- **event_logs** — storage: EVM logs with natural PK `(block_number, log_index)`. BYTEA columns for ~45% space savings over hex TEXT.
- **indexer_meta** — state: holds `highest_seeded_block`. Single row doubles as seeder's distributed lock target.
- **worker_heartbeats** — liveness: per-worker heartbeat for the `/status` endpoint.

## Quick Start

```bash
# Set your RPC endpoint
export RPC_URL=https://eth-mainnet.g.alchemy.com/v2/YOUR_KEY

# Start everything
docker-compose up

# Optional: configure start block and worker settings
export START_BLOCK=18000000
export WORKER_BATCH_SIZE=10
export WORKER_CONCURRENCY=10
docker-compose up
```

## API

### Query Logs

```bash
# All logs in a block range
curl "http://localhost:8080/api/v1/logs?from_block=18000000&to_block=18000100"

# Filter by contract address
curl "http://localhost:8080/api/v1/logs?from_block=18000000&to_block=18000100&contract_address=0xdead..."

# Filter by event signature (topic0)
curl "http://localhost:8080/api/v1/logs?from_block=18000000&to_block=18000100&topic0=0xddf2..."

# Pagination
curl "http://localhost:8080/api/v1/logs?from_block=18000000&to_block=18000100&limit=100&offset=200"
```

### Status

```bash
curl "http://localhost:8080/api/v1/status"
```

### Health Check

```bash
curl "http://localhost:8080/health"
```

## Configuration

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | (required) | PostgreSQL connection string |
| `RPC_URL` | (required, workers) | EVM RPC endpoint |
| `START_BLOCK` | `0` | Block number to start indexing from |
| `WORKER_BATCH_SIZE` | `10` | Blocks claimed per batch |
| `WORKER_CONCURRENCY` | `10` | Concurrent block processing per worker |
| `LISTEN_ADDR` | `:8080` | API server listen address |

## Testing

```bash
# Integration tests (requires Docker)
go test ./... -v -count=1

# Skip integration tests
go test ./... -short
```

## Design Decisions

- **PostgreSQL as sole infrastructure** — one dependency = one failure mode. SKIP LOCKED replaces a message broker; FOR UPDATE NOWAIT replaces leader election.
- **BYTEA over hex TEXT** — EVM hashes are 32 bytes; hex doubles that + `0x` prefix. ~45% space savings, API handles encoding on output.
- **Natural PK `(block_number, log_index)`** — EVM-guaranteed unique. Enables `ON CONFLICT DO NOTHING` for idempotent writes without a synthetic key.
- **Partial indexes** — coordination queries touch ~200 rows out of millions. Tiny, fast indexes on `status IN ('pending', 'failed')`.

Full list including language, driver, and framework choices: [docs/adr/decisions.md](docs/adr/decisions.md)

## What's Stubbed (Production Roadmap)

- **Chain reorgs**: Logs a warning; production needs reorg detection + re-indexing
- **ABI decoding**: Stores raw topics/data; production needs event type registry
- **Table partitioning**: Single table; production needs `PARTITION BY RANGE (block_number)`
- **Rate limiting**: Trusts callers; production needs per-IP limits
- **Metrics**: Basic logging; production needs Prometheus + Grafana
