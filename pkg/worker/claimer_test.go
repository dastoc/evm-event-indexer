package worker

import (
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/stretchr/testify/assert"
)

func TestTopicOrNil(t *testing.T) {
	topic0 := common.HexToHash("0xaaaa")
	topic1 := common.HexToHash("0xbbbb")
	topics := []common.Hash{topic0, topic1}

	tests := []struct {
		name   string
		topics []common.Hash
		index  int
		isNil  bool
		want   []byte
	}{
		{"first topic", topics, 0, false, topic0.Bytes()},
		{"second topic", topics, 1, false, topic1.Bytes()},
		{"out of bounds index 2", topics, 2, true, nil},
		{"out of bounds index 3", topics, 3, true, nil},
		{"empty slice index 0", nil, 0, true, nil},
		{"empty slice index 1", []common.Hash{}, 1, true, nil},
		{"single topic index 0", []common.Hash{topic0}, 0, false, topic0.Bytes()},
		{"single topic index 1", []common.Hash{topic0}, 1, true, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := topicOrNil(tt.topics, tt.index)
			if tt.isNil {
				assert.Nil(t, got)
			} else {
				assert.Equal(t, tt.want, got)
			}
		})
	}
}
