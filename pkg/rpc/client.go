package rpc

import (
	"context"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
)

// Client defines the interface for interacting with an EVM RPC node.
// This interface enables mocking in tests.
type Client interface {
	BlockNumber(ctx context.Context) (uint64, error)
	FilterLogs(ctx context.Context, blockNum int64) ([]types.Log, error)
	Close()
}

// EthClient wraps go-ethereum's ethclient for EVM RPC calls.
type EthClient struct {
	client *ethclient.Client
}

func NewClient(rpcURL string) (*EthClient, error) {
	client, err := ethclient.Dial(rpcURL)
	if err != nil {
		return nil, fmt.Errorf("dial RPC: %w", err)
	}
	return &EthClient{client: client}, nil
}

func (c *EthClient) BlockNumber(ctx context.Context) (uint64, error) {
	return c.client.BlockNumber(ctx)
}

func (c *EthClient) FilterLogs(ctx context.Context, blockNum int64) ([]types.Log, error) {
	bn := big.NewInt(blockNum)
	query := ethereum.FilterQuery{
		FromBlock: bn,
		ToBlock:   bn,
	}
	logs, err := c.client.FilterLogs(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("filter logs for block %d: %w", blockNum, err)
	}
	return logs, nil
}

func (c *EthClient) Close() {
	c.client.Close()
}
