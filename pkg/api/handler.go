package api

import (
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Handler implements the query API endpoints.
type Handler struct {
	pool   *pgxpool.Pool
	logger zerolog.Logger
}

func NewHandler(pool *pgxpool.Pool, logger zerolog.Logger) *Handler {
	return &Handler{
		pool:   pool,
		logger: logger.With().Str("component", "api").Logger(),
	}
}

// logParams holds parsed and validated query parameters for the /logs endpoint.
type logParams struct {
	FromBlock       int64
	ToBlock         int64
	ContractAddress []byte
	Topic0          []byte
	Limit           int
	Offset          int
}

// logEntry is the JSON response shape for a single event log.
type logEntry struct {
	BlockNumber      int64  `json:"block_number"`
	LogIndex         int    `json:"log_index"`
	TransactionHash  string `json:"transaction_hash"`
	TransactionIndex int    `json:"transaction_index"`
	ContractAddress  string `json:"contract_address"`
	Topic0           string `json:"topic0,omitempty"`
	Topic1           string `json:"topic1,omitempty"`
	Topic2           string `json:"topic2,omitempty"`
	Topic3           string `json:"topic3,omitempty"`
	Data             string `json:"data,omitempty"`
	BlockHash        string `json:"block_hash"`
	Removed          bool   `json:"removed"`
}

// GetLogs handles GET /api/v1/logs
func (h *Handler) GetLogs(w http.ResponseWriter, r *http.Request) {
	params, err := parseLogParams(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Build query dynamically with parameterized placeholders.
	query := "SELECT block_number, log_index, transaction_hash, " +
		"transaction_index, contract_address, topic0, topic1, " +
		"topic2, topic3, data, block_hash, removed " +
		"FROM event_logs WHERE "

	args := []interface{}{}
	argIdx := 1

	// Block range (always required).
	query += fmt.Sprintf("block_number BETWEEN $%d AND $%d", argIdx, argIdx+1)
	args = append(args, params.FromBlock, params.ToBlock)
	argIdx += 2

	if params.ContractAddress != nil {
		query += fmt.Sprintf(" AND contract_address = $%d", argIdx)
		args = append(args, params.ContractAddress)
		argIdx++
	}

	if params.Topic0 != nil {
		query += fmt.Sprintf(" AND topic0 = $%d", argIdx)
		args = append(args, params.Topic0)
		argIdx++
	}

	query += " ORDER BY block_number, log_index"
	query += fmt.Sprintf(" LIMIT $%d OFFSET $%d", argIdx, argIdx+1)
	args = append(args, params.Limit, params.Offset)

	rows, err := h.pool.Query(r.Context(), query, args...)
	if err != nil {
		h.logger.Error().Err(err).Msg("query failed")
		writeError(w, http.StatusInternalServerError, "query failed")
		return
	}
	defer rows.Close()

	results := []logEntry{}
	for rows.Next() {
		var (
			blockNum  int64
			logIdx    int
			txHash    []byte
			txIdx     int
			addr      []byte
			t0, t1    []byte
			t2, t3    []byte
			data      []byte
			blockHash []byte
			removed   bool
		)
		if err := rows.Scan(&blockNum, &logIdx, &txHash, &txIdx, &addr,
			&t0, &t1, &t2, &t3, &data, &blockHash, &removed); err != nil {
			h.logger.Error().Err(err).Msg("scan failed")
			writeError(w, http.StatusInternalServerError, "scan failed")
			return
		}
		results = append(results, logEntry{
			BlockNumber:      blockNum,
			LogIndex:         logIdx,
			TransactionHash:  "0x" + hex.EncodeToString(txHash),
			TransactionIndex: txIdx,
			ContractAddress:  "0x" + hex.EncodeToString(addr),
			Topic0:           hexOrEmpty(t0),
			Topic1:           hexOrEmpty(t1),
			Topic2:           hexOrEmpty(t2),
			Topic3:           hexOrEmpty(t3),
			Data:             hexOrEmpty(data),
			BlockHash:        "0x" + hex.EncodeToString(blockHash),
			Removed:          removed,
		})
	}
	if err := rows.Err(); err != nil {
		h.logger.Error().Err(err).Msg("rows iteration error")
		writeError(w, http.StatusInternalServerError, "query error")
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"logs":  results,
		"count": len(results),
	})
}

// GetStatus handles GET /api/v1/status
func (h *Handler) GetStatus(w http.ResponseWriter, r *http.Request) {
	type statusRow struct {
		Status string `json:"status"`
		Count  int64  `json:"count"`
	}

	rows, err := h.pool.Query(r.Context(), `
		SELECT status, COUNT(*) FROM block_tasks GROUP BY status ORDER BY status
	`)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "query failed")
		return
	}
	defer rows.Close()

	statuses := []statusRow{}
	for rows.Next() {
		var s statusRow
		if err := rows.Scan(&s.Status, &s.Count); err != nil {
			writeError(w, http.StatusInternalServerError, "scan failed")
			return
		}
		statuses = append(statuses, s)
	}

	// Active workers.
	var workerCount int
	h.pool.QueryRow(r.Context(), `
		SELECT COUNT(*) FROM worker_heartbeats
		WHERE last_heartbeat > now() - INTERVAL '30 seconds'
	`).Scan(&workerCount)

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"block_tasks":    statuses,
		"active_workers": workerCount,
	})
}

// Health handles GET /health
func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	if err := h.pool.Ping(r.Context()); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func parseLogParams(r *http.Request) (logParams, error) {
	q := r.URL.Query()

	fromStr := q.Get("from_block")
	toStr := q.Get("to_block")
	if fromStr == "" || toStr == "" {
		return logParams{}, fmt.Errorf("from_block and to_block are required")
	}

	from, err := strconv.ParseInt(fromStr, 10, 64)
	if err != nil {
		return logParams{}, fmt.Errorf("invalid from_block: %w", err)
	}
	to, err := strconv.ParseInt(toStr, 10, 64)
	if err != nil {
		return logParams{}, fmt.Errorf("invalid to_block: %w", err)
	}
	if from > to {
		return logParams{}, fmt.Errorf("from_block must be <= to_block")
	}

	const maxBlockRange = 10000
	if to-from > maxBlockRange {
		return logParams{}, fmt.Errorf("block range exceeds maximum of %d", maxBlockRange)
	}

	p := logParams{
		FromBlock: from,
		ToBlock:   to,
		Limit:     1000,
		Offset:    0,
	}

	if v := q.Get("contract_address"); v != "" {
		b, err := decodeHex(v)
		if err != nil {
			return logParams{}, fmt.Errorf("invalid contract_address: %w", err)
		}
		p.ContractAddress = b
	}

	if v := q.Get("topic0"); v != "" {
		b, err := decodeHex(v)
		if err != nil {
			return logParams{}, fmt.Errorf("invalid topic0: %w", err)
		}
		p.Topic0 = b
	}

	if v := q.Get("limit"); v != "" {
		l, err := strconv.Atoi(v)
		if err != nil || l < 1 {
			return logParams{}, fmt.Errorf("invalid limit")
		}
		if l > 10000 {
			l = 10000
		}
		p.Limit = l
	}

	if v := q.Get("offset"); v != "" {
		o, err := strconv.Atoi(v)
		if err != nil || o < 0 {
			return logParams{}, fmt.Errorf("invalid offset")
		}
		p.Offset = o
	}

	return p, nil
}

// decodeHex decodes a hex string, stripping the optional "0x" prefix.
func decodeHex(s string) ([]byte, error) {
	if len(s) >= 2 && s[:2] == "0x" {
		s = s[2:]
	}
	return hex.DecodeString(s)
}

func hexOrEmpty(b []byte) string {
	if b == nil {
		return ""
	}
	return "0x" + hex.EncodeToString(b)
}
