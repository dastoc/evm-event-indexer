package api

import (
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecodeHex(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    []byte
		wantErr bool
	}{
		{"with 0x prefix", "0xdeadbeef", []byte{0xde, 0xad, 0xbe, 0xef}, false},
		{"without prefix", "deadbeef", []byte{0xde, 0xad, 0xbe, 0xef}, false},
		{"empty string", "", []byte{}, false},
		{"odd length", "0xabc", nil, true},
		{"invalid chars", "0xZZZZ", nil, true},
		{"just 0x", "0x", []byte{}, false},
		{"single byte", "0xff", []byte{0xff}, false},
		{"uppercase", "0xDEADBEEF", []byte{0xde, 0xad, 0xbe, 0xef}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decodeHex(tt.input)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func TestHexOrEmpty(t *testing.T) {
	tests := []struct {
		name  string
		input []byte
		want  string
	}{
		{"nil", nil, ""},
		{"empty slice", []byte{}, "0x"},
		{"normal bytes", []byte{0xde, 0xad}, "0xdead"},
		{"single byte", []byte{0xff}, "0xff"},
		{"zero byte", []byte{0x00}, "0x00"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, hexOrEmpty(tt.input))
		})
	}
}

func makeRequest(queryParams map[string]string) *http.Request {
	u := &url.URL{Path: "/api/v1/logs"}
	q := u.Query()
	for k, v := range queryParams {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()
	return &http.Request{URL: u}
}

func TestParseLogParams(t *testing.T) {
	tests := []struct {
		name    string
		params  map[string]string
		wantErr string
		check   func(t *testing.T, p logParams)
	}{
		{
			name:   "valid basic",
			params: map[string]string{"from_block": "0", "to_block": "100"},
			check: func(t *testing.T, p logParams) {
				assert.Equal(t, int64(0), p.FromBlock)
				assert.Equal(t, int64(100), p.ToBlock)
				assert.Equal(t, 1000, p.Limit)
				assert.Equal(t, 0, p.Offset)
				assert.Nil(t, p.ContractAddress)
				assert.Nil(t, p.Topic0)
			},
		},
		{
			name:    "missing from_block",
			params:  map[string]string{"to_block": "10"},
			wantErr: "from_block and to_block are required",
		},
		{
			name:    "missing to_block",
			params:  map[string]string{"from_block": "0"},
			wantErr: "from_block and to_block are required",
		},
		{
			name:    "from > to",
			params:  map[string]string{"from_block": "10", "to_block": "5"},
			wantErr: "from_block must be <= to_block",
		},
		{
			name:    "range too large",
			params:  map[string]string{"from_block": "0", "to_block": "10001"},
			wantErr: "block range exceeds maximum",
		},
		{
			name:    "non-numeric from_block",
			params:  map[string]string{"from_block": "abc", "to_block": "10"},
			wantErr: "invalid from_block",
		},
		{
			name:    "non-numeric to_block",
			params:  map[string]string{"from_block": "0", "to_block": "xyz"},
			wantErr: "invalid to_block",
		},
		{
			name:    "invalid contract_address hex",
			params:  map[string]string{"from_block": "0", "to_block": "10", "contract_address": "0xZZZZ"},
			wantErr: "invalid contract_address",
		},
		{
			name:    "invalid topic0 hex",
			params:  map[string]string{"from_block": "0", "to_block": "10", "topic0": "notahex"},
			wantErr: "invalid topic0",
		},
		{
			name:    "limit zero",
			params:  map[string]string{"from_block": "0", "to_block": "10", "limit": "0"},
			wantErr: "invalid limit",
		},
		{
			name:    "limit negative",
			params:  map[string]string{"from_block": "0", "to_block": "10", "limit": "-1"},
			wantErr: "invalid limit",
		},
		{
			name:    "offset negative",
			params:  map[string]string{"from_block": "0", "to_block": "10", "offset": "-1"},
			wantErr: "invalid offset",
		},
		{
			name:    "offset non-numeric",
			params:  map[string]string{"from_block": "0", "to_block": "10", "offset": "abc"},
			wantErr: "invalid offset",
		},
		{
			name:   "limit capped at 10000",
			params: map[string]string{"from_block": "0", "to_block": "10", "limit": "99999"},
			check: func(t *testing.T, p logParams) {
				assert.Equal(t, 10000, p.Limit)
			},
		},
		{
			name:   "valid with all params",
			params: map[string]string{"from_block": "5", "to_block": "15", "contract_address": "0xdead", "topic0": "0xbeef", "limit": "50", "offset": "10"},
			check: func(t *testing.T, p logParams) {
				assert.Equal(t, int64(5), p.FromBlock)
				assert.Equal(t, int64(15), p.ToBlock)
				assert.Equal(t, []byte{0xde, 0xad}, p.ContractAddress)
				assert.Equal(t, []byte{0xbe, 0xef}, p.Topic0)
				assert.Equal(t, 50, p.Limit)
				assert.Equal(t, 10, p.Offset)
			},
		},
		{
			name:   "exact max range boundary",
			params: map[string]string{"from_block": "0", "to_block": "10000"},
			check: func(t *testing.T, p logParams) {
				assert.Equal(t, int64(0), p.FromBlock)
				assert.Equal(t, int64(10000), p.ToBlock)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := makeRequest(tt.params)
			p, err := parseLogParams(r)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
			} else {
				require.NoError(t, err)
				if tt.check != nil {
					tt.check(t, p)
				}
			}
		})
	}
}
