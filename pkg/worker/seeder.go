package worker

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"

	"github.com/evm-indexer/pkg/rpc"
)

// Seeder polls the chain head and inserts new block_tasks rows.
//
// Leader election is implicit: the seeder locks the indexer_meta row with
// FOR UPDATE NOWAIT. Losers get PostgreSQL error 55P03 and skip the cycle.
type Seeder struct {
	pool         *pgxpool.Pool
	rpcClient    rpc.Client
	interval     time.Duration
	maxSeedBatch int64
	logger       zerolog.Logger
}

func NewSeeder(pool *pgxpool.Pool, rpcClient rpc.Client, interval time.Duration, maxSeedBatch int64, logger zerolog.Logger) *Seeder {
	return &Seeder{
		pool:         pool,
		rpcClient:    rpcClient,
		interval:     interval,
		maxSeedBatch: maxSeedBatch,
		logger:       logger.With().Str("component", "seeder").Logger(),
	}
}

// Run starts the seeding loop. It blocks until ctx is cancelled.
func (s *Seeder) Run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	// Seed immediately on startup, then on ticker.
	s.seed(ctx)

	for {
		select {
		case <-ctx.Done():
			s.logger.Info().Msg("seeder shutting down")
			return
		case <-ticker.C:
			s.seed(ctx)
		}
	}
}

// isLockNotAvailable checks for PostgreSQL error 55P03 (expected under normal contention).
func isLockNotAvailable(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "55P03"
	}
	return false
}

func (s *Seeder) seed(ctx context.Context) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		s.logger.Error().Err(err).Msg("failed to begin transaction")
		return
	}
	defer tx.Rollback(ctx)

	// Acquire exclusive lock — losers skip this cycle.
	var highest int64
	err = tx.QueryRow(ctx, `
		SELECT value::bigint FROM indexer_meta
		WHERE key = 'highest_seeded_block'
		FOR UPDATE NOWAIT
	`).Scan(&highest)
	if err != nil {
		if !isLockNotAvailable(err) {
			// Real DB error — log it so it's not invisible.
			s.logger.Error().Err(err).Msg("failed to acquire seed lock")
		}
		return
	}

	chainHead, err := s.rpcClient.BlockNumber(ctx)
	if err != nil {
		s.logger.Error().Err(err).Msg("failed to get chain head")
		return
	}

	head := int64(chainHead)
	if head <= highest {
		if err := tx.Commit(ctx); err != nil {
			s.logger.Error().Err(err).Msg("failed to commit (no new blocks)")
		}
		return
	}

	// Cap the batch size to avoid a huge INSERT if we're far behind.
	target := head
	if target-highest > s.maxSeedBatch {
		target = highest + s.maxSeedBatch
	}

	ct, err := tx.Exec(ctx, `
		INSERT INTO block_tasks (block_number, status)
		SELECT generate_series($1::bigint, $2::bigint), 'pending'
		ON CONFLICT DO NOTHING
	`, highest+1, target)
	if err != nil {
		s.logger.Error().Err(err).Msg("failed to seed blocks")
		return
	}

	_, err = tx.Exec(ctx, `
		UPDATE indexer_meta SET value = $1::bigint::text
		WHERE key = 'highest_seeded_block'
	`, target)
	if err != nil {
		s.logger.Error().Err(err).Msg("failed to update highest_seeded_block")
		return
	}

	if err := tx.Commit(ctx); err != nil {
		s.logger.Error().Err(err).Msg("failed to commit seeded blocks")
		return
	}

	s.logger.Info().
		Int64("from", highest+1).
		Int64("to", target).
		Int64("count", ct.RowsAffected()).
		Msg("seeded new blocks")
}

// SeedRange inserts a specific range of blocks. Used for initial backfill setup.
func SeedRange(ctx context.Context, pool *pgxpool.Pool, from, to int64) error {
	_, err := pool.Exec(ctx, `
		INSERT INTO block_tasks (block_number, status)
		SELECT generate_series($1::bigint, $2::bigint), 'pending'
		ON CONFLICT DO NOTHING
	`, from, to)
	if err != nil {
		return err
	}

	// Update highest_seeded_block if needed.
	_, err = pool.Exec(ctx, `
		UPDATE indexer_meta SET value = GREATEST(value::bigint, $1::bigint)::text
		WHERE key = 'highest_seeded_block'
	`, to)
	return err
}
