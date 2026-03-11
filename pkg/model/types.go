package model

import "time"

// BlockTask represents a unit of work in the coordination layer.
type BlockTask struct {
	BlockNumber  int64
	Status       string
	WorkerID     *string
	ClaimedAt    *time.Time
	CompletedAt  *time.Time
	AttemptCount int16
	ErrorMessage *string
}

// EventLog represents an EVM event log stored in the database.
type EventLog struct {
	BlockNumber      int64  `json:"block_number"`
	LogIndex         int    `json:"log_index"`
	TransactionHash  []byte `json:"transaction_hash"`
	TransactionIndex int    `json:"transaction_index"`
	ContractAddress  []byte `json:"contract_address"`
	Topic0           []byte `json:"topic0,omitempty"`
	Topic1           []byte `json:"topic1,omitempty"`
	Topic2           []byte `json:"topic2,omitempty"`
	Topic3           []byte `json:"topic3,omitempty"`
	Data             []byte `json:"data,omitempty"`
	BlockHash        []byte `json:"block_hash"`
	Removed          bool   `json:"removed"`
}

// WorkerHeartbeat tracks worker liveness.
type WorkerHeartbeat struct {
	WorkerID      string
	LastHeartbeat time.Time
	BlocksDone    int64
	StartedAt     time.Time
}
