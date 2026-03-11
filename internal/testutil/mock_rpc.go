package testutil

import (
	"context"
	"fmt"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// MockRPCClient implements rpc.Client for testing. It generates deterministic
// logs and supports simulating RPC failures for specific blocks.
type MockRPCClient struct {
	mu           sync.Mutex
	blockNumber  uint64
	logsPerBlock int
	CallCount    int
	FailBlocks   map[int64]bool
}

// NewMockRPC creates a MockRPCClient that reports chainHead as the latest
// block and generates logsPerBlock synthetic logs for each FilterLogs call.
func NewMockRPC(chainHead uint64, logsPerBlock int) *MockRPCClient {
	return &MockRPCClient{
		blockNumber:  chainHead,
		logsPerBlock: logsPerBlock,
		FailBlocks:   make(map[int64]bool),
	}
}

func (m *MockRPCClient) BlockNumber(ctx context.Context) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.blockNumber, nil
}

func (m *MockRPCClient) FilterLogs(ctx context.Context, blockNum int64) ([]types.Log, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.CallCount++

	if m.FailBlocks[blockNum] {
		return nil, fmt.Errorf("simulated RPC failure for block %d", blockNum)
	}

	logs := make([]types.Log, m.logsPerBlock)
	for i := range logs {
		logs[i] = types.Log{
			Address:     common.HexToAddress(fmt.Sprintf("0x%040x", blockNum%256)),
			Topics:      []common.Hash{common.HexToHash(fmt.Sprintf("0x%064x", i))},
			Data:        []byte(fmt.Sprintf("data-block-%d-log-%d", blockNum, i)),
			BlockNumber: uint64(blockNum),
			TxHash:      common.HexToHash(fmt.Sprintf("0x%064x", blockNum*1000+int64(i))),
			TxIndex:     uint(i),
			BlockHash:   common.HexToHash(fmt.Sprintf("0x%064x", blockNum)),
			Index:       uint(i),
			Removed:     false,
		}
	}
	return logs, nil
}

func (m *MockRPCClient) Close() {}
