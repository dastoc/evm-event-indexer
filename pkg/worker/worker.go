package worker

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"

	"github.com/evm-indexer/pkg/rpc"
)

// Config holds worker configuration.
type Config struct {
	BatchSize    int
	Concurrency  int
	SeedInterval time.Duration
	// RecoveryInterval is how often to check for stale claims.
	RecoveryInterval time.Duration
	// StaleTimeout is how long a claimed block can be held before it's considered stale.
	StaleTimeout time.Duration
	// MaxRetries is the maximum number of attempts for a block before giving up.
	MaxRetries int
	// MaxSeedBatch caps the number of blocks inserted per seed cycle.
	MaxSeedBatch int64
	// HeartbeatInterval controls how often the worker sends heartbeats.
	HeartbeatInterval time.Duration
}

func DefaultConfig() Config {
	return Config{
		BatchSize:         10,
		Concurrency:       10,
		SeedInterval:      5 * time.Second,
		RecoveryInterval:  30 * time.Second,
		StaleTimeout:      2 * time.Minute,
		MaxRetries:        3,
		MaxSeedBatch:      10000,
		HeartbeatInterval: 10 * time.Second,
	}
}

// Worker orchestrates the seeder, claimer, and recovery goroutines.
type Worker struct {
	id         string
	pool       *pgxpool.Pool
	rpcClient  rpc.Client
	config     Config
	logger     zerolog.Logger
	blocksDone atomic.Int64
}

// New creates a Worker with a hostname-pid-random unique ID.
func New(pool *pgxpool.Pool, rpcClient rpc.Client, config Config, logger zerolog.Logger) *Worker {
	hostname, _ := os.Hostname()
	id := fmt.Sprintf("%s-%d-%d", hostname, os.Getpid(), rand.IntN(10000))

	return &Worker{
		id:        id,
		pool:      pool,
		rpcClient: rpcClient,
		config:    config,
		logger:    logger.With().Str("worker_id", id).Logger(),
	}
}

func (w *Worker) ID() string {
	return w.id
}

// IncrementBlocksDone is called by the claimer after each successful block.
func (w *Worker) IncrementBlocksDone() {
	w.blocksDone.Add(1)
}

// Run starts all worker goroutines and blocks until ctx is cancelled.
// It handles graceful shutdown by waiting for in-flight work to complete.
func (w *Worker) Run(ctx context.Context) error {
	w.logger.Info().Msg("worker starting")

	// Register heartbeat.
	_, err := w.pool.Exec(ctx, `
		INSERT INTO worker_heartbeats (worker_id, last_heartbeat, started_at)
		VALUES ($1, now(), now())
		ON CONFLICT (worker_id) DO UPDATE
		SET last_heartbeat = now(), started_at = now(), blocks_done = 0
	`, w.id)
	if err != nil {
		w.logger.Error().Err(err).Msg("failed to register heartbeat")
		return fmt.Errorf("register heartbeat: %w", err)
	}

	var wg sync.WaitGroup

	seeder := NewSeeder(w.pool, w.rpcClient, w.config.SeedInterval, w.config.MaxSeedBatch, w.logger)
	claimer := NewClaimer(w.pool, w.rpcClient, w.id, w.config.BatchSize, w.config.Concurrency, w.config.MaxRetries, w.logger, w)
	recovery := NewRecovery(w.pool, w.config.RecoveryInterval, w.config.StaleTimeout, w.logger)

	wg.Add(4)
	go func() { defer wg.Done(); seeder.Run(ctx) }()
	go func() { defer wg.Done(); claimer.Run(ctx) }()
	go func() { defer wg.Done(); recovery.Run(ctx) }()
	go func() { defer wg.Done(); w.heartbeatLoop(ctx) }()

	wg.Wait()
	w.logger.Info().Msg("worker shut down cleanly")
	return nil
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(w.config.HeartbeatInterval)
	defer ticker.Stop()

	const maxConsecutiveFailures = 3
	consecutiveFailures := 0

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, err := w.pool.Exec(ctx, `
				UPDATE worker_heartbeats
				SET last_heartbeat = now(), blocks_done = $2
				WHERE worker_id = $1
			`, w.id, w.blocksDone.Load())
			if err != nil {
				consecutiveFailures++
				w.logger.Error().Err(err).
					Int("consecutive_failures", consecutiveFailures).
					Msg("heartbeat failed")
				if consecutiveFailures >= maxConsecutiveFailures {
					w.logger.Fatal().Msg("too many consecutive heartbeat failures, shutting down")
				}
			} else {
				consecutiveFailures = 0
			}
		}
	}
}
