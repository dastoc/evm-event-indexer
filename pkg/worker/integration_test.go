package worker_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rs/zerolog"

	"github.com/evm-indexer/internal/testutil"
	"github.com/evm-indexer/pkg/db"
	"github.com/evm-indexer/pkg/worker"
)

func TestSingleWorkerProcessesAllBlocks(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const numBlocks = 50
	const logsPerBlock = 3

	mockRPC := testutil.NewMockRPC(uint64(numBlocks-1), logsPerBlock)

	// Seed metadata and block tasks.
	err := db.SeedMeta(ctx, pool, 0)
	require.NoError(t, err)
	err = worker.SeedRange(ctx, pool, 0, int64(numBlocks-1))
	require.NoError(t, err)

	logger := zerolog.Nop()
	cfg := worker.DefaultConfig()
	cfg.BatchSize = 10
	cfg.Concurrency = 5

	w := worker.New(pool, mockRPC, cfg, logger)

	// Run worker until all blocks are done.
	workerCtx, workerCancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		w.Run(workerCtx)
		close(done)
	}()

	// Poll for completion.
	require.Eventually(t, func() bool {
		var count int64
		pool.QueryRow(ctx, "SELECT COUNT(*) FROM block_tasks WHERE status = 'done'").Scan(&count)
		return count == numBlocks
	}, 20*time.Second, 200*time.Millisecond, "not all blocks completed")

	workerCancel()
	<-done

	// Verify: no duplicates.
	var dupCount int64
	err = pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT block_number, log_index, COUNT(*)
			FROM event_logs GROUP BY block_number, log_index
			HAVING COUNT(*) > 1
		) dupes
	`).Scan(&dupCount)
	require.NoError(t, err)
	assert.Equal(t, int64(0), dupCount, "found duplicate event logs")

	// Verify: correct total log count.
	var logCount int64
	err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM event_logs").Scan(&logCount)
	require.NoError(t, err)
	assert.Equal(t, int64(numBlocks*logsPerBlock), logCount)

	// Verify: no gaps.
	var noGaps bool
	err = pool.QueryRow(ctx, `
		SELECT COUNT(*) = (MAX(block_number) - MIN(block_number) + 1)
		FROM block_tasks WHERE status = 'done'
	`).Scan(&noGaps)
	require.NoError(t, err)
	assert.True(t, noGaps, "found gaps in processed blocks")
}

func TestTwoWorkersConcurrentProcessing(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const numBlocks = 100
	const logsPerBlock = 2

	mockRPC := testutil.NewMockRPC(uint64(numBlocks-1), logsPerBlock)

	err := db.SeedMeta(ctx, pool, 0)
	require.NoError(t, err)
	err = worker.SeedRange(ctx, pool, 0, int64(numBlocks-1))
	require.NoError(t, err)

	logger := zerolog.Nop()
	cfg := worker.DefaultConfig()
	cfg.BatchSize = 5
	cfg.Concurrency = 3

	// Start two workers.
	w1 := worker.New(pool, mockRPC, cfg, logger)
	w2 := worker.New(pool, mockRPC, cfg, logger)

	workerCtx, workerCancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); w1.Run(workerCtx) }()
	go func() { defer wg.Done(); w2.Run(workerCtx) }()

	require.Eventually(t, func() bool {
		var count int64
		pool.QueryRow(ctx, "SELECT COUNT(*) FROM block_tasks WHERE status = 'done'").Scan(&count)
		return count == numBlocks
	}, 30*time.Second, 200*time.Millisecond, "not all blocks completed with 2 workers")

	workerCancel()
	wg.Wait()

	// Verify: no duplicates.
	var dupCount int64
	pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT block_number, log_index, COUNT(*)
			FROM event_logs GROUP BY block_number, log_index
			HAVING COUNT(*) > 1
		) dupes
	`).Scan(&dupCount)
	assert.Equal(t, int64(0), dupCount, "found duplicate event logs with concurrent workers")

	// Verify: correct total.
	var logCount int64
	pool.QueryRow(ctx, "SELECT COUNT(*) FROM event_logs").Scan(&logCount)
	assert.Equal(t, int64(numBlocks*logsPerBlock), logCount)

	// Verify: both workers did work (load was distributed).
	var w1Done, w2Done int64
	pool.QueryRow(ctx, "SELECT COUNT(*) FROM block_tasks WHERE worker_id = $1 AND status = 'done'", w1.ID()).Scan(&w1Done)
	pool.QueryRow(ctx, "SELECT COUNT(*) FROM block_tasks WHERE worker_id = $1 AND status = 'done'", w2.ID()).Scan(&w2Done)
	assert.Greater(t, w1Done, int64(0), "worker 1 did no work")
	assert.Greater(t, w2Done, int64(0), "worker 2 did no work")
	t.Logf("Work distribution: worker1=%d, worker2=%d", w1Done, w2Done)
}

func TestStaleClaimRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const numBlocks = 20
	const logsPerBlock = 1

	mockRPC := testutil.NewMockRPC(uint64(numBlocks-1), logsPerBlock)

	err := db.SeedMeta(ctx, pool, 0)
	require.NoError(t, err)
	err = worker.SeedRange(ctx, pool, 0, int64(numBlocks-1))
	require.NoError(t, err)

	// Simulate a crashed worker by manually claiming blocks 0-4 with old timestamp.
	_, err = pool.Exec(ctx, `
		UPDATE block_tasks
		SET status = 'claimed', worker_id = 'dead-worker', claimed_at = now() - INTERVAL '5 minutes',
			attempt_count = 1
		WHERE block_number < 5
	`)
	require.NoError(t, err)

	logger := zerolog.Nop()
	cfg := worker.DefaultConfig()
	cfg.BatchSize = 5
	cfg.Concurrency = 3
	cfg.RecoveryInterval = 1 * time.Second // Fast recovery for testing.
	cfg.StaleTimeout = 3 * time.Second     // Short timeout for testing.

	w := worker.New(pool, mockRPC, cfg, logger)
	workerCtx, workerCancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { w.Run(workerCtx); close(done) }()

	// All blocks should eventually complete, including the "stale" ones.
	require.Eventually(t, func() bool {
		var count int64
		pool.QueryRow(ctx, "SELECT COUNT(*) FROM block_tasks WHERE status = 'done'").Scan(&count)
		return count == numBlocks
	}, 30*time.Second, 200*time.Millisecond, "stale blocks not recovered")

	workerCancel()
	<-done

	// Verify completeness.
	var logCount int64
	pool.QueryRow(ctx, "SELECT COUNT(*) FROM event_logs").Scan(&logCount)
	assert.Equal(t, int64(numBlocks*logsPerBlock), logCount)
}

// TestStaleClaimRecoveryWithMinuteTimeout is a regression test for the
// PostgreSQL interval format bug. Go's time.Duration.String() produces
// "2m0s" which PostgreSQL cannot parse as an interval. The fix converts
// to seconds: "120 seconds".
func TestStaleClaimRecoveryWithMinuteTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const numBlocks = 5

	mockRPC := testutil.NewMockRPC(uint64(numBlocks-1), 1)

	err := db.SeedMeta(ctx, pool, 0)
	require.NoError(t, err)
	err = worker.SeedRange(ctx, pool, 0, int64(numBlocks-1))
	require.NoError(t, err)

	// Simulate stale claims with timestamps far in the past.
	_, err = pool.Exec(ctx, `
		UPDATE block_tasks
		SET status = 'claimed', worker_id = 'dead-worker',
		    claimed_at = now() - INTERVAL '10 minutes', attempt_count = 1
		WHERE block_number < $1
	`, numBlocks)
	require.NoError(t, err)

	logger := zerolog.Nop()
	cfg := worker.DefaultConfig()
	cfg.BatchSize = 5
	cfg.Concurrency = 3
	cfg.RecoveryInterval = 500 * time.Millisecond
	// Use 2 * time.Minute — the default that previously broke due to "2m0s".
	cfg.StaleTimeout = 2 * time.Minute

	w := worker.New(pool, mockRPC, cfg, logger)
	workerCtx, workerCancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { w.Run(workerCtx); close(done) }()

	// Recovery should reset these stale blocks, then the claimer processes them.
	require.Eventually(t, func() bool {
		var count int64
		pool.QueryRow(ctx, "SELECT COUNT(*) FROM block_tasks WHERE status = 'done'").Scan(&count)
		return count == numBlocks
	}, 30*time.Second, 200*time.Millisecond, "recovery with 2m timeout failed — interval format bug?")

	workerCancel()
	<-done
}

func TestFailedBlockRetries(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const numBlocks = 10
	const logsPerBlock = 1

	mockRPC := testutil.NewMockRPC(uint64(numBlocks-1), logsPerBlock)
	// Block 5 always fails.
	mockRPC.FailBlocks[5] = true

	err := db.SeedMeta(ctx, pool, 0)
	require.NoError(t, err)
	err = worker.SeedRange(ctx, pool, 0, int64(numBlocks-1))
	require.NoError(t, err)

	logger := zerolog.Nop()
	cfg := worker.DefaultConfig()
	cfg.BatchSize = 3
	cfg.Concurrency = 2

	w := worker.New(pool, mockRPC, cfg, logger)
	workerCtx, workerCancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { w.Run(workerCtx); close(done) }()

	// Wait for all non-failing blocks to complete and block 5 to hit max retries.
	require.Eventually(t, func() bool {
		var doneCount int64
		pool.QueryRow(ctx, "SELECT COUNT(*) FROM block_tasks WHERE status = 'done'").Scan(&doneCount)
		var failedCount int64
		pool.QueryRow(ctx, "SELECT COUNT(*) FROM block_tasks WHERE status = 'failed' AND attempt_count >= 3").Scan(&failedCount)
		return doneCount == numBlocks-1 && failedCount == 1
	}, 20*time.Second, 200*time.Millisecond, "blocks not in expected state")

	workerCancel()
	<-done

	// Block 5 should be in 'failed' with attempt_count >= 3.
	var status string
	var attempts int16
	err = pool.QueryRow(ctx, "SELECT status, attempt_count FROM block_tasks WHERE block_number = 5").Scan(&status, &attempts)
	require.NoError(t, err)
	assert.Equal(t, "failed", status)
	assert.GreaterOrEqual(t, attempts, int16(3))

	// All other blocks should have their logs.
	var logCount int64
	pool.QueryRow(ctx, "SELECT COUNT(*) FROM event_logs").Scan(&logCount)
	assert.Equal(t, int64((numBlocks-1)*logsPerBlock), logCount)
}
