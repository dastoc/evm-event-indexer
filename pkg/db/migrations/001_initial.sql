-- Block coordination layer
CREATE TABLE IF NOT EXISTS block_tasks (
    block_number   BIGINT PRIMARY KEY,
    status         TEXT NOT NULL DEFAULT 'pending',
    worker_id      TEXT,
    claimed_at     TIMESTAMPTZ,
    completed_at   TIMESTAMPTZ,
    attempt_count  SMALLINT NOT NULL DEFAULT 0,
    error_message  TEXT,
    CONSTRAINT valid_status CHECK (status IN ('pending', 'claimed', 'done', 'failed'))
);

-- Partial indexes: only index the rows workers actually query
CREATE INDEX IF NOT EXISTS idx_block_tasks_claimable ON block_tasks (block_number)
    WHERE status IN ('pending', 'failed') AND attempt_count < 3;

CREATE INDEX IF NOT EXISTS idx_block_tasks_stale ON block_tasks (claimed_at)
    WHERE status = 'claimed';

-- Indexed event logs
CREATE TABLE IF NOT EXISTS event_logs (
    block_number      BIGINT NOT NULL,
    log_index         INTEGER NOT NULL,
    transaction_hash  BYTEA NOT NULL,
    transaction_index INTEGER NOT NULL,
    contract_address  BYTEA NOT NULL,
    topic0            BYTEA,
    topic1            BYTEA,
    topic2            BYTEA,
    topic3            BYTEA,
    data              BYTEA,
    block_hash        BYTEA NOT NULL,
    removed           BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (block_number, log_index)
);

CREATE INDEX IF NOT EXISTS idx_logs_contract_block
    ON event_logs (contract_address, block_number);
CREATE INDEX IF NOT EXISTS idx_logs_topic0_block
    ON event_logs (topic0, block_number);
CREATE INDEX IF NOT EXISTS idx_logs_contract_topic0_block
    ON event_logs (contract_address, topic0, block_number);

-- Operational metadata
CREATE TABLE IF NOT EXISTS indexer_meta (
    key    TEXT PRIMARY KEY,
    value  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS worker_heartbeats (
    worker_id      TEXT PRIMARY KEY,
    last_heartbeat TIMESTAMPTZ NOT NULL,
    blocks_done    BIGINT NOT NULL DEFAULT 0,
    started_at     TIMESTAMPTZ NOT NULL
);
