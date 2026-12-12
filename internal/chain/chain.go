// Package chain describes the built-in knowledge the proxy has about each
// chain family: how to read the head height, how to verify the upstream is
// on the right network, and which errors mean "this node cannot serve this
// call, try another one".
package chain

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/lictl/coin-proxy/internal/config"
)

// Kind is a chain family.
type Kind string

// Supported chain families.
const (
	EVM     Kind = "evm"
	Solana  Kind = "solana"
	Bitcoin Kind = "bitcoin"
)

// ProbeMethod is an optional method probed for availability. Only a
// "method not found"-style answer marks it unsupported; any other answer
// (including invalid params) means the method exists.
type ProbeMethod struct {
	Method string
	Params string
}

// Spec is the per-family behaviour.
type Spec struct {
	Kind            Kind
	HeightMethod    string
	HeightParams    string
	ParseHeight     func(json.RawMessage) (uint64, error)
	RESTHealthPath  string
	ParseRESTHeight func([]byte) (uint64, error)
	DefaultMaxLag   uint64
	IdentityMethod  string
	CheckIdentity   func(result json.RawMessage, c config.Chain) error
	CannotServe     *regexp.Regexp
	CannotServeCode map[int]bool
	ProbeMethods    []ProbeMethod
}

// For returns the spec for a kind.
func For(kind string) (*Spec, error) {
	switch Kind(kind) {
	case EVM:
		return evmSpec, nil
	case Solana:
		return solanaSpec, nil
	case Bitcoin:
		return bitcoinSpec, nil
	}
	return nil, fmt.Errorf("unknown chain kind %q", kind)
}

const zeroHash = `"0x0000000000000000000000000000000000000000000000000000000000000000"`

var evmSpec = &Spec{
	Kind:          EVM,
	HeightMethod:  "eth_blockNumber",
	ParseHeight:   parseHexQuantity,
	DefaultMaxLag: 5,
	// Note: "header not found" is also the answer for a future block; the
	// proxy then tries the other upstreams and returns the last answer.
	CannotServe:    regexp.MustCompile(`(?i)missing trie node|header not found|pruned|historical state|state (is )?not available|archive|required historical state|old data not available`),
	IdentityMethod: "eth_chainId",
	CheckIdentity: func(res json.RawMessage, c config.Chain) error {
		if c.ChainID == 0 {
			return nil
		}
		got, err := parseHexQuantity(res)
		if err != nil {
			return err
		}
		if got != c.ChainID {
			return fmt.Errorf("chain id %d, want %d", got, c.ChainID)
		}
		return nil
	},
	ProbeMethods: []ProbeMethod{
		{"debug_traceTransaction", "[" + zeroHash + "]"},
		{"trace_transaction", "[" + zeroHash + "]"},
		{"txpool_status", "[]"},
		{"eth_getBlockReceipts", `["0x0"]`},
	},
}

var solanaSpec = &Spec{
	Kind:            Solana,
	HeightMethod:    "getSlot",
	HeightParams:    `[{"commitment":"confirmed"}]`,
	ParseHeight:     parseNumber,
	DefaultMaxLag:   50,
	CannotServe:     regexp.MustCompile(`(?i)not available from this node|long-term storage|block not available|minimum context slot|first available block`),
	CannotServeCode: map[int]bool{-32004: true, -32007: true, -32009: true, -32011: true, -32014: true, -32016: true},
	IdentityMethod:  "getGenesisHash",
	CheckIdentity: func(res json.RawMessage, c config.Chain) error {
		if c.GenesisHash == "" {
			return nil
		}
		var got string
		if err := json.Unmarshal(res, &got); err != nil {
			return err
		}
		if got != c.GenesisHash {
			return fmt.Errorf("genesis hash %s, want %s", got, c.GenesisHash)
		}
		return nil
	},
}

var bitcoinSpec = &Spec{
	Kind:            Bitcoin,
	HeightMethod:    "getblockcount",
	ParseHeight:     parseNumber,
	RESTHealthPath:  "/blocks/tip/height", // Esplora (Blockstream, mempool.space)
	ParseRESTHeight: func(b []byte) (uint64, error) { return strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64) },
	DefaultMaxLag:   1,
	CannotServe:     regexp.MustCompile(`(?i)txindex|pruned|block not available|not found on disk`),
	IdentityMethod:  "getblockchaininfo",
	CheckIdentity: func(res json.RawMessage, c config.Chain) error {
		if c.Network == "" {
			return nil
		}
		var info struct {
			Chain string `json:"chain"`
		}
		if err := json.Unmarshal(res, &info); err != nil {
			return err
		}
		if info.Chain != c.Network {
			return fmt.Errorf("network %q, want %q", info.Chain, c.Network)
		}
		return nil
	},
	ProbeMethods: []ProbeMethod{
		{"getmempoolinfo", "[]"},
		{"estimatesmartfee", "[6]"},
		{"getindexinfo", "[]"},
	},
}

func parseHexQuantity(raw json.RawMessage) (uint64, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimPrefix(s, "0x"), 16, 64)
}

func parseNumber(raw json.RawMessage) (uint64, error) {
	var n uint64
	err := json.Unmarshal(raw, &n)
	return n, err
}
