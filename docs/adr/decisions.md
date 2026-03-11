# Architecture Decision Records

| ID | Decision | Context | Key Tradeoff |
|----|----------|---------|--------------|
| 001 | PostgreSQL as sole infrastructure | Need storage, coordination, and state in one system | Simplicity vs. throughput ceiling at ~50 workers |
| 002 | SKIP LOCKED for work coordination | Conflict-free block claiming without a message broker | Zero dependencies vs. polling-based (not real-time) |
| 003 | BYTEA storage over hex TEXT | EVM hashes/addresses stored as raw bytes | ~45% space savings vs. not human-readable in raw SQL |
| 004 | Natural PK (block_number, log_index) | Composite key is EVM-guaranteed unique | Idempotent ON CONFLICT writes vs. no single scalar ID |
| 005 | Partial indexes for coordination | Coordination queries touch ~200 rows out of millions | Tiny fast indexes vs. predicates must match queries exactly |
| 006 | pgx over lib/pq | Binary protocol driver for PostgreSQL | Batch API + binary BYTEA performance vs. larger API surface |
| 007 | chi router + zerolog | Lightweight HTTP routing + structured logging | stdlib-compatible vs. no built-in request validation |
| 008 | At-least-once with idempotent writes | Delivery semantics for distributed processing | Simple crash recovery vs. wasted RPC on rare duplicates |
