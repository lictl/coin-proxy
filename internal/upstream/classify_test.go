package upstream

import (
	"net/http"
	"testing"

	"github.com/lictl/coin-proxy/internal/chain"
	"github.com/lictl/coin-proxy/internal/jsonrpc"
)

func TestClassifyRPCError(t *testing.T) {
	evm, _ := chain.For("evm")
	sol, _ := chain.For("solana")
	btc, _ := chain.For("bitcoin")
	cases := []struct {
		spec *chain.Spec
		code int
		msg  string
		want Kind
	}{
		{evm, -32601, "the method debug_traceTransaction does not exist/is not available", Unsupported},
		{evm, -32000, "method not whitelisted", Unsupported},
		{evm, -32000, "Method eth_getLogs is not available on your plan", Unsupported},
		{evm, -32005, "daily request count exceeded, request rate limited", QuotaExceeded},
		{btc, -32003, "daily request limit reached", QuotaExceeded},
		{evm, -32000, "Monthly capacity limit exceeded. Upgrade your plan", QuotaExceeded},
		{evm, -32000, "You've exceeded your monthly quota", QuotaExceeded},
		{evm, -32000, "credits exhausted", QuotaExceeded},
		{evm, -32005, "limit exceeded", RateLimited},
		{evm, -32000, "per-second request limit reached", RateLimited},
		{evm, -32000, "Too Many Requests", RateLimited},
		{evm, -32000, "missing trie node abc (path )", CannotServe},
		{evm, 3, "execution reverted: method not allowed", OK},
		{evm, -32000, "execution reverted", OK},
		{evm, -32602, "invalid argument 0", OK},
		{evm, -32000, "nonce too low", OK},
		{sol, -32011, "Transaction history is not available from this node", CannotServe},
		{sol, -32602, "Invalid param: WrongSize", OK},
		{btc, -5, "No such mempool or blockchain transaction. Use -txindex or provide a block hash", CannotServe},
		{btc, -5, "Block not found", OK},
		{btc, -32601, "Method not found", Unsupported},
	}
	for _, c := range cases {
		got := ClassifyRPCError(c.spec, &jsonrpc.Error{Code: c.code, Message: c.msg})
		if got != c.want {
			t.Errorf("%s %d %q: got %s, want %s", c.spec.Kind, c.code, c.msg, got, c.want)
		}
	}
}

func TestClassifyJSONRPC(t *testing.T) {
	evm, _ := chain.For("evm")
	h := http.Header{}
	if o, _ := ClassifyJSONRPC(evm, 200, []byte(`{"jsonrpc":"2.0","id":1,"result":null}`), h, nil, false); o.Kind != OK {
		t.Errorf("null result: %s", o.Kind)
	}
	if o, _ := ClassifyJSONRPC(evm, 200, []byte(`<html>bad gateway</html>`), h, nil, false); o.Kind != Failure {
		t.Errorf("html: %s", o.Kind)
	}
	h.Set("Retry-After", "7")
	if o, _ := ClassifyJSONRPC(evm, 429, nil, h, nil, false); o.Kind != RateLimited || o.RetryAfter.Seconds() != 7 {
		t.Errorf("429: %+v", o)
	}
	if o, _ := ClassifyJSONRPC(evm, 503, []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal"}}`), http.Header{}, nil, false); o.Kind != Failure {
		t.Errorf("503 with rpc error: %s", o.Kind)
	}
	// Bitcoin Core 1.0 style.
	btc, _ := chain.For("bitcoin")
	if o, _ := ClassifyJSONRPC(btc, 200, []byte(`{"result":870000,"error":null,"id":1}`), http.Header{}, nil, false); o.Kind != OK {
		t.Errorf("btc 1.0: %s", o.Kind)
	}
}
