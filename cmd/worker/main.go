package main

import (
	"context"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/evm-indexer/pkg/db"
	"github.com/evm-indexer/pkg/rpc"
	"github.com/evm-indexer/pkg/worker"
)

func main() {
	logger := zerolog.New(os.Stdout).With().Timestamp().Logger()
	log.Logger = logger

	// Required env vars.
	databaseURL := mustEnv("DATABASE_URL")
	rpcURL := mustEnv("RPC_URL")

	startBlock := int64(0)
	if v := os.Getenv("START_BLOCK"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			logger.Fatal().Err(err).Msg("invalid START_BLOCK")
		}
		startBlock = n
	}

	// Optional config.
	cfg := worker.DefaultConfig()
	if v := os.Getenv("WORKER_BATCH_SIZE"); v != "" {
		n, _ := strconv.Atoi(v)
		if n > 0 {
			cfg.BatchSize = n
		}
	}
	if v := os.Getenv("WORKER_CONCURRENCY"); v != "" {
		n, _ := strconv.Atoi(v)
		if n > 0 {
			cfg.Concurrency = n
		}
	}
	if v := os.Getenv("MAX_RETRIES"); v != "" {
		n, _ := strconv.Atoi(v)
		if n > 0 {
			cfg.MaxRetries = n
		}
	}
	if v := os.Getenv("MAX_SEED_BATCH"); v != "" {
		n, _ := strconv.ParseInt(v, 10, 64)
		if n > 0 {
			cfg.MaxSeedBatch = n
		}
	}
	if v := os.Getenv("HEARTBEAT_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err == nil && d > 0 {
			cfg.HeartbeatInterval = d
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle OS signals for graceful shutdown.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		sig := <-sigCh
		logger.Info().Str("signal", sig.String()).Msg("shutdown signal received, finishing in-flight blocks...")
		cancel()
	}()

	// Database.
	pool, err := db.NewPool(ctx, databaseURL)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to connect to database")
	}
	defer pool.Close()

	// Run migrations.
	if err := db.RunMigrations(ctx, pool); err != nil {
		logger.Fatal().Err(err).Msg("failed to run migrations")
	}

	// Seed initial metadata.
	if err := db.SeedMeta(ctx, pool, startBlock); err != nil {
		logger.Fatal().Err(err).Msg("failed to seed metadata")
	}

	// RPC client.
	rpcClient, err := rpc.NewClient(rpcURL)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to connect to RPC")
	}
	defer rpcClient.Close()

	// Start worker.
	w := worker.New(pool, rpcClient, cfg, logger)
	logger.Info().Str("worker_id", w.ID()).Msg("starting worker")

	if err := w.Run(ctx); err != nil {
		logger.Fatal().Err(err).Msg("worker exited with error")
	}
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatal().Str("key", key).Msg("required environment variable not set")
	}
	return v
}
