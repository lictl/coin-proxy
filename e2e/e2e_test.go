//go:build e2e

// Package e2e runs coin-proxy in Docker against real anvil and bitcoind
// nodes plus fault-injecting upstreams. Run with `make e2e`.
// Set E2E_KEEP=1 to leave the stack running afterwards.
package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	proxyURL   = "http://127.0.0.1:18545"
	adminURL   = "http://127.0.0.1:19545"
	adminToken = "e2e-admin"
	chaosA     = "http://127.0.0.1:18601/__chaos"
	chaosSolA  = "http://127.0.0.1:18602/__chaos"
)

var configDir string

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	dir, err := os.MkdirTemp("", "coinproxy-e2e-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(dir)
	// Docker Desktop shares /var/folders but the container user must read it.
	_ = os.Chmod(dir, 0o755)
	raw, err := os.ReadFile("testdata/config.yaml")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), raw, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	configDir = dir

	if err := compose("up", "-d", "--build", "--wait", "--wait-timeout", "300"); err != nil {
		fmt.Fprintln(os.Stderr, "compose up:", err)
		_ = compose("logs", "--tail", "100")
		_ = compose("down", "-v")
		return 1
	}
	if os.Getenv("E2E_KEEP") == "" {
		defer func() { _ = compose("down", "-v") }()
	}
	if err := waitReady(90 * time.Second); err != nil {
		fmt.Fprintln(os.Stderr, "proxy not ready:", err)
		_ = compose("logs", "--tail", "200", "proxy")
		return 1
	}
	code := m.Run()
	if code != 0 {
		_ = compose("logs", "--tail", "200", "proxy")
	}
	return code
}

func compose(args ...string) error {
	cmd := exec.Command("docker", append([]string{"compose", "-f", "docker-compose.yml"}, args...)...)
	cmd.Env = append(os.Environ(), "E2E_CONFIG_DIR="+configDir)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	return cmd.Run()
}

func waitReady(d time.Duration) error {
	want := map[string]int{"eth": 2, "eth-rl": 2, "sol": 2, "btc": 1}
	deadline := time.Now().Add(d)
	var last string
	for time.Now().Before(deadline) {
		resp, err := http.Get(proxyURL + "/healthz")
		if err == nil {
			var h struct {
				Healthy map[string]int `json:"healthy_upstreams"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&h)
			resp.Body.Close()
			ok := true
			for c, n := range want {
				if h.Healthy[c] < n {
					ok = false
				}
			}
			if ok {
				return nil
			}
			last = fmt.Sprint(h.Healthy)
		} else {
			last = err.Error()
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("timeout; last: %s", last)
}

// ---- helpers ----

type rpcResp struct {
	ID     json.RawMessage `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func post(t *testing.T, url, body string) (int, []byte) {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func rpc(t *testing.T, chain, method string, params ...any) rpcResp {
	t.Helper()
	if params == nil {
		params = []any{}
	}
	req, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	code, b := post(t, proxyURL+"/"+chain, string(req))
	if code != 200 {
		t.Fatalf("%s %s: http %d %s", chain, method, code, b)
	}
	var r rpcResp
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatalf("%s %s: bad json %s", chain, method, b)
	}
	return r
}

func mustResult(t *testing.T, chain, method string, params ...any) json.RawMessage {
	t.Helper()
	r := rpc(t, chain, method, params...)
	if r.Error != nil {
		t.Fatalf("%s %s: rpc error %d %s", chain, method, r.Error.Code, r.Error.Message)
	}
	return r.Result
}

func setChaos(t *testing.T, url string, c map[string]any) {
	t.Helper()
	b, _ := json.Marshal(c)
	if code, body := post(t, url, string(b)); code != 200 {
		t.Fatalf("set chaos: %d %s", code, body)
	}
}

type upStatus struct {
	Name        string   `json:"name"`
	URL         string   `json:"url"`
	Protocol    string   `json:"protocol"`
	State       string   `json:"state"`
	Height      uint64   `json:"height"`
	Batch       string   `json:"batch"`
	Total       uint64   `json:"requests_total"`
	Unsupported []string `json:"unsupported_methods"`
}

func admin(t *testing.T, method, path, body string) (int, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, adminURL+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+adminToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("admin %s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func status(t *testing.T, chain, name string) (upStatus, bool) {
	t.Helper()
	_, b := admin(t, "GET", "/admin/status", "")
	var chains []struct {
		Name      string     `json:"name"`
		Upstreams []upStatus `json:"upstreams"`
	}
	if err := json.Unmarshal(b, &chains); err != nil {
		t.Fatalf("status: %v %s", err, b)
	}
	for _, c := range chains {
		if c.Name != chain {
			continue
		}
		for _, u := range c.Upstreams {
			if u.Name == name {
				return u, true
			}
		}
	}
	return upStatus{}, false
}

func waitState(t *testing.T, chain, name string, d time.Duration, ok func(upStatus) bool) upStatus {
	t.Helper()
	deadline := time.Now().Add(d)
	var s upStatus
	for time.Now().Before(deadline) {
		s, _ = status(t, chain, name)
		if ok(s) {
			return s
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("%s/%s: condition not met in %s; last status %+v", chain, name, d, s)
	return s
}

func stateIs(want ...string) func(upStatus) bool {
	return func(s upStatus) bool { return slices.Contains(want, s.State) }
}

func resetChaosA(t *testing.T) {
	setChaos(t, chaosA, map[string]any{"mode": "ok"})
	admin(t, "POST", "/admin/chains/eth/upstreams/chaos-a/reset", "")
	waitState(t, "eth", "chaos-a", 30*time.Second, stateIs("healthy"))
}

// hammer sends n concurrent calls and fails on any error.
func hammer(t *testing.T, chain, method string, n int) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make(chan string, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":[]}`, i, method)
			resp, err := http.Post(proxyURL+"/"+chain, "application/json", strings.NewReader(body))
			if err != nil {
				errs <- err.Error()
				return
			}
			defer resp.Body.Close()
			var r rpcResp
			b, _ := io.ReadAll(resp.Body)
			if json.Unmarshal(b, &r) != nil || r.Error != nil || len(r.Result) == 0 {
				errs <- string(b)
			}
		}()
	}
	wg.Wait()
	close(errs)
	var all []string
	for e := range errs {
		all = append(all, e)
	}
	if len(all) > 0 {
		t.Fatalf("%d/%d calls failed, first: %s", len(all), n, all[0])
	}
}

// ---- EVM ----

func TestEVMBasics(t *testing.T) {
	if got := string(mustResult(t, "eth", "eth_chainId")); got != `"0x7a69"` {
		t.Fatalf("chainId = %s", got)
	}
	mustResult(t, "eth", "eth_blockNumber")
	mustResult(t, "eth", "eth_getBlockByNumber", "latest", false)

	code, b := post(t, proxyURL+"/eth", `[{"jsonrpc":"2.0","id":1,"method":"eth_chainId"},{"jsonrpc":"2.0","id":"two","method":"eth_blockNumber"},{"jsonrpc":"2.0","id":3,"method":"eth_gasPrice"}]`)
	var arr []rpcResp
	if code != 200 || json.Unmarshal(b, &arr) != nil || len(arr) != 3 {
		t.Fatalf("batch: %d %s", code, b)
	}
	for _, r := range arr {
		if r.Error != nil {
			t.Fatalf("batch item error: %s", b)
		}
	}
	if s, _ := status(t, "eth", "anvil-b"); s.Batch != "yes" {
		t.Fatalf("anvil batch support = %q, want yes", s.Batch)
	}
}

func TestEVMRevertPassedThrough(t *testing.T) {
	// Calling an address with no code and invalid data succeeds; a call
	// with bad params must come back as a client error, not "no upstream".
	r := rpc(t, "eth", "eth_getBalance", "not-an-address", "latest")
	if r.Error == nil || r.Error.Code == -32050 {
		t.Fatalf("expected upstream's invalid params error, got %+v", r)
	}
	s, _ := status(t, "eth", "anvil-b")
	if s.State != "healthy" {
		t.Fatalf("client error hurt upstream health: %+v", s)
	}
}

func TestEVMWrongChainExcluded(t *testing.T) {
	s := waitState(t, "eth", "wrong-chain", 10*time.Second, stateIs("wrong_chain"))
	before := s.Total
	hammer(t, "eth", "eth_chainId", 30)
	s, _ = status(t, "eth", "wrong-chain")
	// Only background probes may reach it, never client calls.
	if s.Total > before+5 {
		t.Fatalf("wrong-chain upstream got traffic: %d -> %d", before, s.Total)
	}
}

func TestEVMFailoverAndHeal(t *testing.T) {
	defer resetChaosA(t)
	setChaos(t, chaosA, map[string]any{"mode": "fail"})
	hammer(t, "eth", "eth_blockNumber", 40)
	waitState(t, "eth", "chaos-a", 10*time.Second, stateIs("circuit_open", "half_open", "down"))

	setChaos(t, chaosA, map[string]any{"mode": "ok"})
	// No admin reset: background probes must heal it on their own.
	waitState(t, "eth", "chaos-a", 30*time.Second, stateIs("healthy"))
}

func TestEVMTimeoutFailover(t *testing.T) {
	defer resetChaosA(t)
	setChaos(t, chaosA, map[string]any{"mode": "hang"})
	start := time.Now()
	hammer(t, "eth", "eth_blockNumber", 10)
	if d := time.Since(start); d > 15*time.Second {
		t.Fatalf("calls took %s despite a healthy second upstream", d)
	}
}

func TestEVMRateLimitCooldown(t *testing.T) {
	defer resetChaosA(t)
	setChaos(t, chaosA, map[string]any{"mode": "ratelimit", "retry_after": 3})
	hammer(t, "eth", "eth_blockNumber", 30)
	s := waitState(t, "eth", "chaos-a", 10*time.Second, stateIs("rate_limited"))
	t.Logf("chaos-a after 429s: %+v", s)
}

func TestEVMUnsupportedMethodLearned(t *testing.T) {
	defer resetChaosA(t)
	setChaos(t, chaosA, map[string]any{"mode": "ok", "unsupported": []string{"web3_clientVersion"}})
	hammer(t, "eth", "web3_clientVersion", 20)
	waitState(t, "eth", "chaos-a", 5*time.Second, func(s upStatus) bool {
		return slices.Contains(s.Unsupported, "web3_clientVersion")
	})
	// Once learned, client calls for it no longer reach chaos-a.
	before := chaosCalls(t, chaosA)
	hammer(t, "eth", "web3_clientVersion", 20)
	if n := chaosCalls(t, chaosA) - before; n > 3 { // allow background probes
		t.Fatalf("chaos-a still received %d calls for an unsupported method", n)
	}
}

func TestEVMBatchFallbackWhenUpstreamRejectsBatches(t *testing.T) {
	defer resetChaosA(t)
	setChaos(t, chaosA, map[string]any{"mode": "ok", "no_batch": true})
	admin(t, "POST", "/admin/chains/eth/upstreams/anvil-b/disable", "")
	defer admin(t, "POST", "/admin/chains/eth/upstreams/anvil-b/enable", "")
	admin(t, "POST", "/admin/chains/eth/upstreams/chaos-a/reset", "")

	for i := range 5 {
		code, b := post(t, proxyURL+"/eth", fmt.Sprintf(`[{"jsonrpc":"2.0","id":%d,"method":"eth_chainId"},{"jsonrpc":"2.0","id":%d,"method":"eth_blockNumber"}]`, 2*i, 2*i+1))
		var arr []rpcResp
		if code != 200 || json.Unmarshal(b, &arr) != nil || len(arr) != 2 || arr[0].Error != nil || arr[1].Error != nil {
			t.Fatalf("batch %d: %d %s", i, code, b)
		}
	}
}

func TestRateLimitSpillover(t *testing.T) {
	limitedBefore, _ := status(t, "eth-rl", "limited")
	spillBefore, _ := status(t, "eth-rl", "spill")
	hammer(t, "eth-rl", "eth_blockNumber", 40)
	limited, _ := status(t, "eth-rl", "limited")
	spill, _ := status(t, "eth-rl", "spill")
	dl, ds := limited.Total-limitedBefore.Total, spill.Total-spillBefore.Total
	t.Logf("limited got %d, spill got %d", dl, ds)
	if dl > 10 {
		t.Fatalf("limited upstream exceeded its budget: %d calls", dl)
	}
	if ds < 25 {
		t.Fatalf("spillover tier got only %d calls", ds)
	}
}

func TestNodeContainerStopAndRecover(t *testing.T) {
	if err := compose("stop", "anvil-b"); err != nil {
		t.Fatal(err)
	}
	restarted := false
	defer func() {
		if !restarted {
			_ = compose("start", "anvil-b")
		}
	}()
	hammer(t, "eth", "eth_chainId", 30)
	waitState(t, "eth", "anvil-b", 15*time.Second, stateIs("circuit_open", "half_open"))

	if err := compose("start", "anvil-b"); err != nil {
		t.Fatal(err)
	}
	restarted = true
	waitState(t, "eth", "anvil-b", 60*time.Second, stateIs("healthy"))
}

// ---- Solana ----

func TestSolana(t *testing.T) {
	mustResult(t, "sol", "getSlot")
	if got := string(mustResult(t, "sol", "getGenesisHash")); got != `"E2EGenesis1111111111111111111111111111111111"` {
		t.Fatalf("genesis %s (routed to wrong network?)", got)
	}
	waitState(t, "sol", "sol-wrong", 10*time.Second, stateIs("wrong_chain"))

	// Unsupported everywhere: the upstream's own error comes back.
	r := rpc(t, "sol", "getProgramAccounts", "11111111111111111111111111111111")
	if r.Error == nil || r.Error.Code != -32601 {
		t.Fatalf("expected -32601, got %+v", r)
	}
	s, _ := status(t, "sol", "sol-a")
	if !slices.Contains(s.Unsupported, "getProgramAccounts") {
		t.Fatalf("unsupported method not learned: %+v", s)
	}
}

func TestSolanaFailover(t *testing.T) {
	defer func() {
		setChaos(t, chaosSolA, map[string]any{"mode": "ok"})
		waitState(t, "sol", "sol-a", 30*time.Second, stateIs("healthy"))
	}()
	setChaos(t, chaosSolA, map[string]any{"mode": "fail"})
	hammer(t, "sol", "getSlot", 30)
}

// ---- Bitcoin ----

func TestBitcoinWalletFlow(t *testing.T) {
	// Bitcoin Core accepts JSON-RPC 1.0 bodies; check passthrough.
	code, b := post(t, proxyURL+"/btc", `{"jsonrpc":"1.0","id":"legacy","method":"getblockchaininfo","params":[]}`)
	if code != 200 || !bytes.Contains(b, []byte(`"regtest"`)) {
		t.Fatalf("getblockchaininfo: %d %s", code, b)
	}

	r := rpc(t, "btc", "createwallet", "e2e")
	if r.Error != nil && !strings.Contains(r.Error.Message, "already exists") {
		t.Fatalf("createwallet: %+v", r.Error)
	}
	var addr string
	if err := json.Unmarshal(mustResult(t, "btc", "getnewaddress"), &addr); err != nil {
		t.Fatal(err)
	}
	var before uint64
	_ = json.Unmarshal(mustResult(t, "btc", "getblockcount"), &before)
	mustResult(t, "btc", "generatetoaddress", 101, addr)
	var after uint64
	_ = json.Unmarshal(mustResult(t, "btc", "getblockcount"), &after)
	if after != before+101 {
		t.Fatalf("height %d -> %d", before, after)
	}

	var txid string
	if err := json.Unmarshal(mustResult(t, "btc", "sendtoaddress", addr, 1.5), &txid); err != nil {
		t.Fatal(err)
	}
	mustResult(t, "btc", "generatetoaddress", 1, addr)
	var tx struct {
		Confirmations int `json:"confirmations"`
	}
	if err := json.Unmarshal(mustResult(t, "btc", "getrawtransaction", txid, true), &tx); err != nil || tx.Confirmations < 1 {
		t.Fatalf("tx %s not confirmed: %+v %v", txid, tx, err)
	}

	// The proxy sees the new height through its probes.
	waitState(t, "btc", "core", 10*time.Second, func(s upStatus) bool { return s.Height >= after })
}

func TestBitcoinCredentialsRedacted(t *testing.T) {
	_, b := admin(t, "GET", "/admin/status", "")
	if bytes.Contains(b, []byte("e2e-secret")) {
		t.Fatal("admin status leaks the bitcoind password")
	}
	_, b = admin(t, "GET", "/admin/config", "")
	if bytes.Contains(b, []byte("e2e-secret")) {
		t.Fatal("admin config leaks the bitcoind password")
	}
}

// ---- features from the consumer backlog ----

func postRaw(t *testing.T, path, body string) (int, http.Header, []byte) {
	t.Helper()
	resp, err := http.Post(proxyURL+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, b
}

func TestBitcoinCache(t *testing.T) {
	admin(t, "POST", "/admin/cache/flush?chain=btc", "")
	// Make sure there are blocks deep enough to be final.
	r := rpc(t, "btc", "createwallet", "e2e")
	if r.Error != nil && !strings.Contains(r.Error.Message, "already") {
		t.Fatalf("createwallet: %+v", r.Error)
	}
	var addr string
	_ = json.Unmarshal(mustResult(t, "btc", "getnewaddress"), &addr)
	mustResult(t, "btc", "generatetoaddress", 10, addr)
	waitState(t, "btc", "core", 10*time.Second, func(s upStatus) bool { return s.Height >= 10 })

	body := `{"jsonrpc":"1.0","id":"c","method":"getblockhash","params":[1]}`
	_, h1, b1 := postRaw(t, "/btc", body)
	_, h2, b2 := postRaw(t, "/btc", body)
	if h1.Get("X-Cache") != "miss" || h2.Get("X-Cache") != "hit" || !bytes.Equal(bytes.TrimSpace(b1), bytes.TrimSpace(b2)) {
		t.Fatalf("getblockhash: %s/%s\n%s\n%s", h1.Get("X-Cache"), h2.Get("X-Cache"), b1, b2)
	}
	var hash string
	var resp rpcResp
	_ = json.Unmarshal(b2, &resp)
	_ = json.Unmarshal(resp.Result, &hash)
	raw := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"getblock","params":[%q,0]}`, hash)
	postRaw(t, "/btc", raw)
	if _, h, _ := postRaw(t, "/btc", raw); h.Get("X-Cache") != "hit" {
		t.Fatal("raw block not served from cache")
	}
	verbose := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"getblock","params":[%q,1]}`, hash)
	postRaw(t, "/btc", verbose)
	if _, h, _ := postRaw(t, "/btc", verbose); h.Get("X-Cache") == "hit" {
		t.Fatal("verbose block (has confirmations) was cached")
	}
	if _, h, _ := postRaw(t, "/btc", `{"jsonrpc":"2.0","id":1,"method":"getblockcount"}`); h.Get("X-Cache") != "" {
		t.Fatal("getblockcount treated as cacheable")
	}
	_, b := admin(t, "GET", "/metrics", "")
	if !bytes.Contains(b, []byte(`coinproxy_cache_requests_total{chain="btc",result="hit"}`)) {
		t.Fatal("cache hits missing from metrics")
	}
}

func TestBitcoinBroadcast(t *testing.T) {
	r := rpc(t, "btc", "createwallet", "e2e")
	if r.Error != nil && !strings.Contains(r.Error.Message, "already") {
		t.Fatalf("createwallet: %+v", r.Error)
	}
	var addr string
	_ = json.Unmarshal(mustResult(t, "btc", "getnewaddress"), &addr)
	mustResult(t, "btc", "generatetoaddress", 101, addr)

	// Build and sign a tx without sending it.
	var funded struct {
		Hex string `json:"hex"`
	}
	raw := mustResult(t, "btc", "createrawtransaction", []any{}, []any{map[string]any{addr: 0.5}})
	var rawHex string
	_ = json.Unmarshal(raw, &rawHex)
	if err := json.Unmarshal(mustResult(t, "btc", "fundrawtransaction", rawHex), &funded); err != nil {
		t.Fatal(err)
	}
	var signed struct {
		Hex      string `json:"hex"`
		Complete bool   `json:"complete"`
	}
	if err := json.Unmarshal(mustResult(t, "btc", "signrawtransactionwithwallet", funded.Hex), &signed); err != nil || !signed.Complete {
		t.Fatalf("sign: %+v %v", signed, err)
	}
	var decoded struct {
		TxID string `json:"txid"`
	}
	_ = json.Unmarshal(mustResult(t, "btc", "decoderawtransaction", signed.Hex), &decoded)

	code, hdr, b := postRaw(t, "/btc/broadcast", signed.Hex)
	var res struct {
		TxID     string   `json:"txid"`
		Upstream string   `json:"upstream"`
		Known    []string `json:"already_known_by"`
	}
	if err := json.Unmarshal(b, &res); err != nil || code != 200 || res.TxID != decoded.TxID || hdr.Get("X-Upstream") != "core" {
		t.Fatalf("broadcast: %d %s (want txid %s)", code, b, decoded.TxID)
	}

	// After mining, a rebroadcast is "already known": success, with the
	// txid computed by the proxy from the raw bytes.
	mustResult(t, "btc", "generatetoaddress", 1, addr)
	code, _, b = postRaw(t, "/btc/broadcast", signed.Hex)
	res = struct {
		TxID     string   `json:"txid"`
		Upstream string   `json:"upstream"`
		Known    []string `json:"already_known_by"`
	}{}
	if err := json.Unmarshal(b, &res); err != nil || code != 200 || res.TxID != decoded.TxID || len(res.Known) != 1 {
		t.Fatalf("rebroadcast: %d %s (want txid %s)", code, b, decoded.TxID)
	}

	// Intercepted JSON-RPC send of a garbage tx: the node's rejection.
	r = rpc(t, "btc", "sendrawtransaction", "00")
	if r.Error == nil || r.Error.Code == -32050 {
		t.Fatalf("bad tx: %+v", r)
	}
}

func TestEVMQuotaExhaustion(t *testing.T) {
	defer resetChaosA(t)
	setChaos(t, chaosA, map[string]any{"mode": "quota"})
	hammer(t, "eth", "eth_blockNumber", 30)
	waitState(t, "eth", "chaos-a", 10*time.Second, stateIs("quota_exhausted"))
	// No more traffic, probes included, until the window resets.
	before := chaosCalls(t, chaosA)
	hammer(t, "eth", "eth_blockNumber", 30)
	time.Sleep(5 * time.Second) // > 2 probe intervals
	if n := chaosCalls(t, chaosA) - before; n != 0 {
		t.Fatalf("exhausted upstream received %d calls", n)
	}
	s, _ := status(t, "eth", "chaos-a")
	t.Logf("chaos-a: %+v", s)
}

func TestEVMRetryOnStatus(t *testing.T) {
	defer resetChaosA(t)
	setChaos(t, chaosA, map[string]any{"mode": "status", "status": 400})
	hammer(t, "eth", "eth_blockNumber", 40)
	s, _ := status(t, "eth", "chaos-a")
	if s.State != "healthy" {
		t.Fatalf("policy 400s hurt chaos-a: %+v", s)
	}
	_, b := admin(t, "GET", "/admin/status", "")
	if !bytes.Contains(b, []byte(`"last_policy_rejection": "policy answer: http 400"`)) {
		t.Fatalf("policy rejections not surfaced: %s", b)
	}
}

// ---- operations ----

func TestHotReload(t *testing.T) {
	path := filepath.Join(configDir, "config.yaml")
	orig, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = os.WriteFile(path, orig, 0o644)
		waitState(t, "eth", "anvil-a-direct", 20*time.Second, func(s upStatus) bool { return s.Name == "" })
	}()
	updated := strings.Replace(string(orig),
		`      - {name: wrong-chain, url: "http://anvil-other:8545"}`,
		`      - {name: wrong-chain, url: "http://anvil-other:8545"}
      - {name: anvil-a-direct, url: "http://anvil-a:8545"}`, 1)
	if updated == string(orig) {
		t.Fatal("test config anchor not found")
	}
	if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
		t.Fatal(err)
	}
	waitState(t, "eth", "anvil-a-direct", 30*time.Second, stateIs("healthy"))

	// A broken file is rejected and the running config stays.
	if err := os.WriteFile(path, []byte("chains: [ {name: x, kind: nope} ]"), 0o644); err != nil {
		t.Fatal(err)
	}
	time.Sleep(7 * time.Second)
	mustResult(t, "eth", "eth_chainId")
}

func TestAdminAPI(t *testing.T) {
	resp, err := http.Get(adminURL + "/admin/status")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("admin without token: %d", resp.StatusCode)
	}

	code, b := admin(t, "POST", "/admin/chains/eth/upstreams", `{"name":"runtime","url":"http://anvil-a:8545","timeout":"2s"}`)
	if code != 200 {
		t.Fatalf("add: %d %s", code, b)
	}
	waitState(t, "eth", "runtime", 20*time.Second, stateIs("healthy"))
	if code, b := admin(t, "DELETE", "/admin/chains/eth/upstreams/runtime", ""); code != 200 {
		t.Fatalf("delete: %d %s", code, b)
	}
	if _, ok := status(t, "eth", "runtime"); ok {
		t.Fatal("runtime upstream still present")
	}
	if code, _ := admin(t, "POST", "/admin/chains/eth/upstreams", `{"name":"bad","url":"ftp://x"}`); code != 400 {
		t.Fatalf("invalid upstream accepted: %d", code)
	}
}

func TestMetrics(t *testing.T) {
	_, b := admin(t, "GET", "/metrics", "")
	for _, want := range []string{"coinproxy_upstream_up", "coinproxy_upstream_requests_total", "coinproxy_client_calls_total", "coinproxy_upstream_height"} {
		if !bytes.Contains(b, []byte(want)) {
			t.Errorf("metrics missing %s", want)
		}
	}
}

func TestClientErrors(t *testing.T) {
	cases := map[string]int{
		`{`:  -32700,
		`[]`: -32600,
	}
	for body, wantCode := range cases {
		_, b := post(t, proxyURL+"/eth", body)
		var r rpcResp
		if json.Unmarshal(b, &r) != nil || r.Error == nil || r.Error.Code != wantCode {
			t.Errorf("%q: got %s, want code %d", body, b, wantCode)
		}
	}
	resp, err := http.Post(proxyURL+"/nope", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Errorf("unknown chain: %d", resp.StatusCode)
	}
	// Oversized body.
	big := `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":["` + strings.Repeat("a", 6<<20) + `"]}`
	resp, err = http.Post(proxyURL+"/eth", "application/json", strings.NewReader(big))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized body: %d", resp.StatusCode)
	}
}

func chaosCalls(t *testing.T, url string) int64 {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var v struct {
		Calls int64 `json:"calls"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&v)
	return v.Calls
}
