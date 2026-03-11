package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/evm-indexer/internal/testutil"
	"github.com/evm-indexer/pkg/api"
	"github.com/evm-indexer/pkg/db"
)

func seedTestLogs(t *testing.T, pool *pgxpool.Pool, numBlocks, logsPerBlock int) {
	t.Helper()
	ctx := context.Background()

	for b := 0; b < numBlocks; b++ {
		for l := 0; l < logsPerBlock; l++ {
			_, err := pool.Exec(ctx, `
				INSERT INTO event_logs (
					block_number, log_index, transaction_hash, transaction_index,
					contract_address, topic0, topic1, data, block_hash, removed
				) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
				ON CONFLICT DO NOTHING
			`,
				b, l,
				make([]byte, 32), // tx hash
				l,
				[]byte{0xde, 0xad, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
					0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, byte(b % 3)}, // contract
				[]byte{0xdd, 0xf2, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
					0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
					0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
					0x00, byte(l % 2)}, // topic0
				make([]byte, 32),  // topic1
				[]byte("test"),    // data
				make([]byte, 32),  // block hash
				false,
			)
			require.NoError(t, err)
		}
	}
}

func TestHealthEndpoint(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	logger := zerolog.Nop()
	router := api.NewRouter(pool, logger)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	var body map[string]string
	json.NewDecoder(rec.Body).Decode(&body)
	assert.Equal(t, "ok", body["status"])
}

func TestGetLogsRequiresBlockRange(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	logger := zerolog.Nop()
	router := api.NewRouter(pool, logger)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

func TestGetLogsWithBlockRange(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	seedTestLogs(t, pool, 100, 3)

	logger := zerolog.Nop()
	router := api.NewRouter(pool, logger)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/logs?from_block=0&to_block=9", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)

	var body struct {
		Logs  []json.RawMessage `json:"logs"`
		Count int               `json:"count"`
	}
	err := json.NewDecoder(rec.Body).Decode(&body)
	require.NoError(t, err)
	assert.Equal(t, 30, body.Count) // 10 blocks * 3 logs
}

func TestGetLogsWithContractFilter(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	seedTestLogs(t, pool, 30, 2)

	logger := zerolog.Nop()
	router := api.NewRouter(pool, logger)

	// Contract address for blocks where b%3 == 0.
	addr := "0xdead000000000000000000000000000000000000"
	req := httptest.NewRequest(http.MethodGet,
		fmt.Sprintf("/api/v1/logs?from_block=0&to_block=29&contract_address=%s", addr), nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)

	var body struct {
		Logs  []json.RawMessage `json:"logs"`
		Count int               `json:"count"`
	}
	json.NewDecoder(rec.Body).Decode(&body)
	// Blocks 0,3,6,9,12,15,18,21,24,27 = 10 blocks * 2 logs = 20.
	assert.Equal(t, 20, body.Count)
}

func TestGetLogsBlockRangeTooLarge(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	logger := zerolog.Nop()
	router := api.NewRouter(pool, logger)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/logs?from_block=0&to_block=20000", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

func TestGetLogsWithPagination(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	seedTestLogs(t, pool, 10, 5)

	logger := zerolog.Nop()
	router := api.NewRouter(pool, logger)

	// First page.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/logs?from_block=0&to_block=9&limit=10&offset=0", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)

	var page1 struct {
		Count int `json:"count"`
	}
	json.NewDecoder(rec.Body).Decode(&page1)
	assert.Equal(t, 10, page1.Count)

	// Second page.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/logs?from_block=0&to_block=9&limit=10&offset=10", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)

	var page2 struct {
		Count int `json:"count"`
	}
	json.NewDecoder(rec.Body).Decode(&page2)
	assert.Equal(t, 10, page2.Count)
}

func TestGetLogsValidation(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	logger := zerolog.Nop()
	router := api.NewRouter(pool, logger)

	tests := []struct {
		name   string
		url    string
		status int
	}{
		{"missing from_block", "/api/v1/logs?to_block=10", http.StatusBadRequest},
		{"missing to_block", "/api/v1/logs?from_block=0", http.StatusBadRequest},
		{"from > to", "/api/v1/logs?from_block=10&to_block=5", http.StatusBadRequest},
		{"range too large", "/api/v1/logs?from_block=0&to_block=10001", http.StatusBadRequest},
		{"non-numeric from_block", "/api/v1/logs?from_block=abc&to_block=10", http.StatusBadRequest},
		{"non-numeric to_block", "/api/v1/logs?from_block=0&to_block=xyz", http.StatusBadRequest},
		{"invalid hex contract_address", "/api/v1/logs?from_block=0&to_block=10&contract_address=0xZZZZ", http.StatusBadRequest},
		{"invalid hex topic0", "/api/v1/logs?from_block=0&to_block=10&topic0=notahex", http.StatusBadRequest},
		{"limit zero", "/api/v1/logs?from_block=0&to_block=10&limit=0", http.StatusBadRequest},
		{"limit negative", "/api/v1/logs?from_block=0&to_block=10&limit=-1", http.StatusBadRequest},
		{"limit non-numeric", "/api/v1/logs?from_block=0&to_block=10&limit=abc", http.StatusBadRequest},
		{"offset negative", "/api/v1/logs?from_block=0&to_block=10&offset=-1", http.StatusBadRequest},
		{"offset non-numeric", "/api/v1/logs?from_block=0&to_block=10&offset=abc", http.StatusBadRequest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tt.url, nil)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			assert.Equal(t, tt.status, rec.Code, "URL: %s", tt.url)
		})
	}
}

func TestStatusEndpoint(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	pool := testutil.SetupTestDB(t)
	ctx := context.Background()

	// Seed some block_tasks.
	db.SeedMeta(ctx, pool, 0)
	pool.Exec(ctx, `
		INSERT INTO block_tasks (block_number, status) VALUES (0, 'done'), (1, 'done'), (2, 'pending')
	`)

	logger := zerolog.Nop()
	router := api.NewRouter(pool, logger)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/status", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)

	var body map[string]interface{}
	json.NewDecoder(rec.Body).Decode(&body)
	assert.Contains(t, body, "block_tasks")
	assert.Contains(t, body, "active_workers")
}
