package worker

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Recovery resets blocks stuck in 'claimed' status after StaleTimeout, returning
// them to 'pending' so other workers can re-process them. The timeout must exceed
// expected processing time to avoid resetting in-flight work.
type Recovery struct {
	pool         *pgxpool.Pool
	interval     time.Duration
	staleTimeout time.Duration
	logger       zerolog.Logger
}

func NewRecovery(pool *pgxpool.Pool, interval, staleTimeout time.Duration, logger zerolog.Logger) *Recovery {
	return &Recovery{
		pool:         pool,
		interval:     interval,
		staleTimeout: staleTimeout,
		logger:       logger.With().Str("component", "recovery").Logger(),
	}
}

// Run starts the recovery loop. It blocks until ctx is cancelled.
func (r *Recovery) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.logger.Info().Msg("recovery shutting down")
			return
		case <-ticker.C:
			r.recover(ctx)
		}
	}
}

func (r *Recovery) recover(ctx context.Context) {
	ct, err := r.pool.Exec(ctx, `
		UPDATE block_tasks
		SET status = 'pending', worker_id = NULL, claimed_at = NULL
		WHERE status = 'claimed'
		  AND claimed_at < now() - $1::interval
	`, fmt.Sprintf("%d seconds", int(r.staleTimeout.Seconds())))
	if err != nil {
		r.logger.Error().Err(err).Msg("failed to recover stale claims")
		return
	}
	if ct.RowsAffected() > 0 {
		r.logger.Warn().Int64("recovered", ct.RowsAffected()).Msg("recovered stale claims")
	}
}
