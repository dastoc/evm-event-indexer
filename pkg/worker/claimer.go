package worker

import (
	"context"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"

	"github.com/evm-indexer/pkg/rpc"
)

// Claimer runs the SKIP LOCKED claim loop — the core coordination mechanism.
//
// Phase 1 (CLAIM): SELECT pending blocks with FOR UPDATE SKIP LOCKED, mark them
// claimed, COMMIT to release row locks quickly. Multiple workers never claim the
// same block because losers skip locked rows.
//
// Phase 2 (PROCESS): Fetch logs via RPC and batch-insert with ON CONFLICT DO NOTHING.
// The worker_id check on the final UPDATE handles the lease-timeout race (recovery
// may have already reset this block).
type Claimer struct {
	pool        *pgxpool.Pool
	rpcClient   rpc.Client
	workerID    string
	batchSize   int
	concurrency int
	maxRetries  int
	logger      zerolog.Logger
	worker      *Worker
}

func NewClaimer(pool *pgxpool.Pool, rpcClient rpc.Client, workerID string, batchSize, concurrency, maxRetries int, logger zerolog.Logger, w *Worker) *Claimer {
	return &Claimer{
		pool:        pool,
		rpcClient:   rpcClient,
		workerID:    workerID,
		batchSize:   batchSize,
		concurrency: concurrency,
		maxRetries:  maxRetries,
		logger:      logger.With().Str("component", "claimer").Logger(),
		worker:      w,
	}
}

// Run starts the claim loop. It blocks until ctx is cancelled.
func (c *Claimer) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			c.logger.Info().Msg("claimer shutting down")
			return
		default:
			if err := c.claimAndProcess(ctx); err != nil {
				c.logger.Error().Err(err).Msg("claim cycle failed")
				// Brief backoff on error to avoid tight error loops.
				select {
				case <-ctx.Done():
					return
				case <-time.After(2 * time.Second):
				}
			}
		}
	}
}

func (c *Claimer) claimAndProcess(ctx context.Context) error {
	// PHASE 1: Claim a batch atomically.
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}

	rows, err := tx.Query(ctx, `
		SELECT block_number FROM block_tasks
		WHERE status IN ('pending', 'failed') AND attempt_count < $2
		ORDER BY block_number ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, c.batchSize, c.maxRetries)
	if err != nil {
		tx.Rollback(ctx)
		return err
	}

	var blocks []int64
	for rows.Next() {
		var bn int64
		if err := rows.Scan(&bn); err != nil {
			rows.Close()
			tx.Rollback(ctx)
			return err
		}
		blocks = append(blocks, bn)
	}
	rows.Close()

	if len(blocks) == 0 {
		tx.Rollback(ctx)
		// No work available — exponential backoff with jitter, capped at 30s.
		backoff := c.backoff(ctx)
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		return nil
	}

	// Reset backoff on successful claim.
	c.resetBackoff()

	_, err = tx.Exec(ctx, `
		UPDATE block_tasks
		SET status = 'claimed', worker_id = $1, claimed_at = now(),
			attempt_count = attempt_count + 1
		WHERE block_number = ANY($2)
	`, c.workerID, blocks)
	if err != nil {
		tx.Rollback(ctx)
		return err
	}

	// Commit to release row locks — other workers can claim other rows now.
	if err := tx.Commit(ctx); err != nil {
		return err
	}

	c.logger.Debug().
		Int64("from", blocks[0]).
		Int64("to", blocks[len(blocks)-1]).
		Int("count", len(blocks)).
		Msg("claimed blocks")

	// PHASE 2: Process blocks concurrently (outside transaction).
	sem := make(chan struct{}, c.concurrency)
	var wg sync.WaitGroup
	for _, bn := range blocks {
		wg.Add(1)
		sem <- struct{}{}
		go func(blockNum int64) {
			defer wg.Done()
			defer func() { <-sem }()
			c.processBlock(ctx, blockNum)
		}(bn)
	}
	wg.Wait()
	return nil
}

// idleBackoff tracks the current backoff duration for idle polling.
var (
	idleBackoffMu    sync.Mutex
	idleBackoffLevel int
)

func (c *Claimer) backoff(ctx context.Context) time.Duration {
	idleBackoffMu.Lock()
	defer idleBackoffMu.Unlock()

	// Exponential backoff: 1s, 2s, 4s, 8s, 16s, 30s (capped).
	const maxBackoff = 30 * time.Second
	base := time.Duration(math.Pow(2, float64(idleBackoffLevel))) * time.Second
	if base > maxBackoff {
		base = maxBackoff
	}
	// Add jitter: ±25%.
	jitter := time.Duration(float64(base) * (0.75 + 0.5*rand.Float64()))
	if idleBackoffLevel < 5 {
		idleBackoffLevel++
	}
	return jitter
}

func (c *Claimer) resetBackoff() {
	idleBackoffMu.Lock()
	defer idleBackoffMu.Unlock()
	idleBackoffLevel = 0
}

func (c *Claimer) processBlock(ctx context.Context, blockNum int64) {
	logs, err := c.rpcClient.FilterLogs(ctx, blockNum)
	if err != nil {
		c.logger.Error().Err(err).Int64("block", blockNum).Msg("failed to fetch logs")
		c.pool.Exec(ctx, `
			UPDATE block_tasks SET status = 'failed', error_message = $1
			WHERE block_number = $2 AND worker_id = $3
		`, err.Error(), blockNum, c.workerID)
		return
	}

	// Batch insert — ON CONFLICT DO NOTHING makes this idempotent.
	if len(logs) > 0 {
		batch := &pgx.Batch{}
		for _, l := range logs {
			batch.Queue(`
				INSERT INTO event_logs (
					block_number, log_index, transaction_hash, transaction_index,
					contract_address, topic0, topic1, topic2, topic3,
					data, block_hash, removed
				) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
				ON CONFLICT (block_number, log_index) DO NOTHING
			`,
				blockNum,
				int(l.Index),
				l.TxHash.Bytes(),
				int(l.TxIndex),
				l.Address.Bytes(),
				topicOrNil(l.Topics, 0),
				topicOrNil(l.Topics, 1),
				topicOrNil(l.Topics, 2),
				topicOrNil(l.Topics, 3),
				l.Data,
				l.BlockHash.Bytes(),
				l.Removed,
			)
		}
		results := c.pool.SendBatch(ctx, batch)
		for range logs {
			if _, err := results.Exec(); err != nil {
				c.logger.Error().Err(err).Int64("block", blockNum).Msg("failed to insert log")
				results.Close()
				c.pool.Exec(ctx, `
					UPDATE block_tasks SET status = 'failed', error_message = $1
					WHERE block_number = $2 AND worker_id = $3
				`, err.Error(), blockNum, c.workerID)
				return
			}
		}
		results.Close()
	}

	// Mark block as done — only if we still own it (handles lease timeout race).
	ct, err := c.pool.Exec(ctx, `
		UPDATE block_tasks SET status = 'done', completed_at = now()
		WHERE block_number = $1 AND worker_id = $2
	`, blockNum, c.workerID)
	if err != nil {
		c.logger.Error().Err(err).Int64("block", blockNum).Msg("failed to mark block done")
		// Attempt to mark as failed so recovery doesn't wait for stale timeout.
		if _, fallbackErr := c.pool.Exec(ctx, `
			UPDATE block_tasks SET status = 'failed', error_message = $1
			WHERE block_number = $2 AND worker_id = $3
		`, err.Error(), blockNum, c.workerID); fallbackErr != nil {
			c.logger.Error().Err(fallbackErr).Int64("block", blockNum).Msg("fallback mark-failed also failed")
		}
		return
	}
	if ct.RowsAffected() == 0 {
		c.logger.Warn().Int64("block", blockNum).Msg("block ownership lost (lease expired?)")
		return
	}

	// Track completion for heartbeat reporting.
	if c.worker != nil {
		c.worker.IncrementBlocksDone()
	}

	c.logger.Debug().Int64("block", blockNum).Int("logs", len(logs)).Msg("processed block")
}

// topicOrNil returns topics[i] as bytes, or nil if i is out of bounds.
func topicOrNil(topics []common.Hash, i int) []byte {
	if i >= len(topics) {
		return nil
	}
	b := topics[i].Bytes()
	return b
}
