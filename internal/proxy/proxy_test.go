package proxy

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lictl/coin-proxy/internal/jsonrpc"
)

// fakeNode is a scriptable EVM-ish JSON-RPC node.
type fakeNode struct {
	t       *testing.T
	srv     *httptest.Server
	chainID uint64
	height  atomic.Uint64
	calls   atomic.Int64
	batches atomic.Int64

	mu          sync.Mutex
	fail        bool            // answer 500
	rateLimited bool            // answer 429
	noBatch     bool            // reject batches
	unsupported map[string]bool // -32601
	delay       time.Duration
	answers     map[string]func(jsonrpc.Request) []byte
	methodCalls map[string]int
}

func newFakeNode(t *testing.T, chainID uint64) *fakeNode {
	f := &fakeNode{t: t, chainID: chainID, unsupported: map[string]bool{},
		answers: map[string]func(jsonrpc.Request) []byte{}, methodCalls: map[string]int{}}
	f.height.Store(100)
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeNode) set(fn func(f *fakeNode)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeNode) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	fail, rl, noBatch := f.fail, f.rateLimited, f.noBatch
	f.mu.Unlock()
	if fail {
		http.Error(w, "boom", http.StatusBadGateway)
		return
	}
	if rl {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "slow down", http.StatusTooManyRequests)
		return
	}
	body, _ := io.ReadAll(r.Body)
	items, batch, err := jsonrpc.ParseBody(body)
	if err != nil {
		_, _ = w.Write(jsonrpc.ErrorResponse(nil, -32700, "parse"))
		return
	}
	if batch {
		// Count client batches only, not the prober's batch-support checks.
		for _, it := range items {
			if it.Req.Method != "eth_blockNumber" {
				f.batches.Add(1)
				break
			}
		}
		if noBatch {
			_, _ = w.Write(jsonrpc.ErrorResponse(nil, -32600, "batch requests are not supported"))
			return
		}
		var out []json.RawMessage
		for _, it := range items {
			out = append(out, f.answer(it.Req))
		}
		b, _ := json.Marshal(out)
		_, _ = w.Write(b)
		return
	}
	_, _ = w.Write(f.answer(items[0].Req))
}

func (f *fakeNode) setAnswer(method string, fn func(jsonrpc.Request) []byte) {
	f.set(func(f *fakeNode) { f.answers[method] = fn })
}

func (f *fakeNode) count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.methodCalls[method]
}

func (f *fakeNode) answer(req jsonrpc.Request) []byte {
	f.calls.Add(1)
	f.mu.Lock()
	unsup := f.unsupported[req.Method]
	custom := f.answers[req.Method]
	delay := f.delay
	f.methodCalls[req.Method]++
	f.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	if custom != nil {
		return custom(req)
	}
	if unsup {
		return jsonrpc.ErrorResponse(req.ID, -32601, "the method "+req.Method+" does not exist/is not available")
	}
	var result any
	switch req.Method {
	case "eth_blockNumber":
		result = fmt.Sprintf("0x%x", f.height.Load())
	case "eth_chainId":
		result = fmt.Sprintf("0x%x", f.chainID)
	case "eth_call":
		return jsonrpc.ErrorResponse(req.ID, 3, "execution reverted: method not allowed")
	default:
		result = f.srv.URL
	}
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	return b
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func newTestManager(t *testing.T, nodes ...*fakeNode) *Manager {
	t.Helper()
	var b strings.Builder
	b.WriteString(`defaults:
  health_interval: 1h
  max_attempts: 3
  failure_threshold: 2
chains:
  - name: eth
    kind: evm
    chain_id: 1
    upstreams:
`)
	for i, n := range nodes {
		fmt.Fprintf(&b, "      - {name: n%d, url: %q, probe_methods: false}\n", i, n.srv.URL)
	}
	m, err := NewManager(t.Context(), writeConfig(t, b.String()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	m.ProbeAll(t.Context())
	return m
}

func call(t *testing.T, h http.Handler, body string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "POST", "/eth", strings.NewReader(body)))
	return rec.Code, rec.Body.String()
}

func TestFailoverAndSelfHeal(t *testing.T) {
	a, b := newFakeNode(t, 1), newFakeNode(t, 1)
	m := newTestManager(t, a, b)
	h := PublicHandler(m)
	a.set(func(f *fakeNode) { f.fail = true })

	for i := range 20 {
		_, out := call(t, h, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"net_version"}`, i))
		if !strings.Contains(out, b.srv.URL) {
			t.Fatalf("call %d: expected answer from b, got %s", i, out)
		}
	}
	ua := m.FindUpstream("eth", "n0")
	if st := ua.State(time.Now()); st != "circuit_open" {
		t.Fatalf("a state = %s, want circuit_open", st)
	}

	// Recover: a probe closes the circuit without client traffic.
	a.set(func(f *fakeNode) { f.fail = false })
	m.ProbeAll(t.Context())
	if st := ua.State(time.Now()); st != "healthy" {
		t.Fatalf("a state after recovery = %s, want healthy", st)
	}
}

func TestRateLimitCooldownAndLearning(t *testing.T) {
	a, b := newFakeNode(t, 1), newFakeNode(t, 1)
	m := newTestManager(t, a, b)
	h := PublicHandler(m)
	a.set(func(f *fakeNode) { f.rateLimited = true })

	for i := range 10 {
		_, out := call(t, h, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"net_version"}`, i))
		if !strings.Contains(out, b.srv.URL) {
			t.Fatalf("expected answer from b, got %s", out)
		}
	}
	ua := m.FindUpstream("eth", "n0")
	if st := ua.State(time.Now()); st != "rate_limited" {
		t.Fatalf("state = %s, want rate_limited", st)
	}
	if ua.EffectiveRPS() < 0 {
		t.Fatalf("expected a learned rate limit, still unlimited")
	}
}

func TestUnsupportedMethodRetriedAndLearned(t *testing.T) {
	a, b := newFakeNode(t, 1), newFakeNode(t, 1)
	m := newTestManager(t, a, b)
	h := PublicHandler(m)
	a.set(func(f *fakeNode) { f.unsupported["debug_traceTransaction"] = true })

	for i := range 10 {
		_, out := call(t, h, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"debug_traceTransaction","params":[]}`, i))
		if !strings.Contains(out, b.srv.URL) {
			t.Fatalf("expected answer from b, got %s", out)
		}
	}
	s := m.FindUpstream("eth", "n0").Snapshot(time.Now())
	if len(s.Unsupported) != 1 || s.Unsupported[0] != "debug_traceTransaction" {
		t.Fatalf("unsupported = %v", s.Unsupported)
	}
	// After learning, a is not asked again.
	before := a.calls.Load()
	call(t, h, `{"jsonrpc":"2.0","id":1,"method":"debug_traceTransaction","params":[]}`)
	if a.calls.Load() != before {
		t.Fatal("unsupported upstream was called again")
	}
}

func TestAllUnsupportedReturnsUpstreamError(t *testing.T) {
	a := newFakeNode(t, 1)
	m := newTestManager(t, a)
	a.set(func(f *fakeNode) { f.unsupported["foo_bar"] = true })
	_, out := call(t, PublicHandler(m), `{"jsonrpc":"2.0","id":7,"method":"foo_bar"}`)
	if !strings.Contains(out, "-32601") || !strings.Contains(out, `"id":7`) {
		t.Fatalf("got %s", out)
	}
}

func TestRevertIsNotAnUpstreamProblem(t *testing.T) {
	a := newFakeNode(t, 1)
	m := newTestManager(t, a)
	_, out := call(t, PublicHandler(m), `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[]}`)
	if !strings.Contains(out, "execution reverted") {
		t.Fatalf("got %s", out)
	}
	if s := m.FindUpstream("eth", "n0").Snapshot(time.Now()); len(s.Unsupported) != 0 {
		t.Fatalf("revert wrongly marked method unsupported: %v", s.Unsupported)
	}
}

func TestBatchPassthroughAndSplit(t *testing.T) {
	a := newFakeNode(t, 1)
	m := newTestManager(t, a)
	h := PublicHandler(m)
	if !m.FindUpstream("eth", "n0").SupportsBatch() {
		t.Fatal("batch support not detected")
	}
	batch := `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"},{"jsonrpc":"2.0","id":"x","method":"net_version"},{"jsonrpc":"2.0","method":"notify"}]`
	before := a.batches.Load()
	_, out := call(t, h, batch)
	var arr []map[string]any
	if err := json.Unmarshal([]byte(out), &arr); err != nil || len(arr) != 2 {
		t.Fatalf("bad batch response %s", out)
	}

	// Without notifications the batch goes through as one request.
	batch = `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"},{"jsonrpc":"2.0","id":2,"method":"net_version"}]`
	call(t, h, batch)
	if a.batches.Load() != before+1 {
		t.Fatalf("expected one passthrough batch, got %d", a.batches.Load()-before)
	}
}

func TestBatchUnsupportedUpstreamGetsSplit(t *testing.T) {
	a := newFakeNode(t, 1)
	a.set(func(f *fakeNode) { f.noBatch = true })
	m := newTestManager(t, a)
	if m.FindUpstream("eth", "n0").SupportsBatch() {
		t.Fatal("batch support wrongly detected")
	}
	_, out := call(t, PublicHandler(m), `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"},{"jsonrpc":"2.0","id":2,"method":"net_version"}]`)
	var arr []map[string]any
	if err := json.Unmarshal([]byte(out), &arr); err != nil || len(arr) != 2 {
		t.Fatalf("bad batch response %s", out)
	}
}

func TestWrongChainExcluded(t *testing.T) {
	good, bad := newFakeNode(t, 1), newFakeNode(t, 56)
	m := newTestManager(t, good, bad)
	if st := m.FindUpstream("eth", "n1").State(time.Now()); st != "wrong_chain" {
		t.Fatalf("state = %s, want wrong_chain", st)
	}
	for range 10 {
		_, out := call(t, PublicHandler(m), `{"jsonrpc":"2.0","id":1,"method":"net_version"}`)
		if !strings.Contains(out, good.srv.URL) {
			t.Fatalf("routed to wrong chain: %s", out)
		}
	}
}

func TestLaggingUpstreamAvoided(t *testing.T) {
	a, b := newFakeNode(t, 1), newFakeNode(t, 1)
	b.height.Store(50) // far behind
	m := newTestManager(t, a, b)
	for range 10 {
		_, out := call(t, PublicHandler(m), `{"jsonrpc":"2.0","id":1,"method":"net_version"}`)
		if !strings.Contains(out, a.srv.URL) {
			t.Fatalf("routed to lagging upstream: %s", out)
		}
	}
}

func TestNoUpstream(t *testing.T) {
	a := newFakeNode(t, 1)
	m := newTestManager(t, a)
	a.set(func(f *fakeNode) { f.fail = true })
	_, out := call(t, PublicHandler(m), `{"jsonrpc":"2.0","id":1,"method":"net_version"}`)
	if !strings.Contains(out, "-32050") || !strings.Contains(out, "all upstream attempts failed; last: n0: http 502") {
		t.Fatalf("expected the upstream's failure in the error, got %s", out)
	}
}

func TestAdminAddRemoveAndReload(t *testing.T) {
	a, b := newFakeNode(t, 1), newFakeNode(t, 1)
	m := newTestManager(t, a)
	adm := AdminHandler(m)

	rec := httptest.NewRecorder()
	adm.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "POST", "/admin/chains/eth/upstreams",
		strings.NewReader(fmt.Sprintf(`{"name":"extra","url":%q,"timeout":"5s","protocol":"jsonrpc"}`, b.srv.URL))))
	if rec.Code != 200 {
		t.Fatalf("add: %d %s", rec.Code, rec.Body)
	}
	if m.FindUpstream("eth", "extra") == nil {
		t.Fatal("extra not added")
	}
	// State of untouched upstream survives the edit.
	if m.FindUpstream("eth", "n0").Snapshot(time.Now()).Total == 0 {
		t.Fatal("n0 state was reset by add")
	}

	rec = httptest.NewRecorder()
	adm.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "POST", "/admin/chains/eth/upstreams/n0/disable", nil))
	if st := m.FindUpstream("eth", "n0").State(time.Now()); st != "disabled" {
		t.Fatalf("state %s", st)
	}

	rec = httptest.NewRecorder()
	adm.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "DELETE", "/admin/chains/eth/upstreams/extra", nil))
	if rec.Code != 200 || m.FindUpstream("eth", "extra") != nil {
		t.Fatalf("delete failed: %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	adm.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "GET", "/admin/status", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"n0"`) {
		t.Fatalf("status: %d %s", rec.Code, rec.Body)
	}
}

func TestRESTAutoDetect(t *testing.T) {
	esplora := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/blocks/tip/height":
			_, _ = io.WriteString(w, "870000")
		case "/api/tx/abc/status":
			_, _ = io.WriteString(w, `{"confirmed":true}`)
		default:
			http.Error(w, "not found", 404)
		}
	}))
	t.Cleanup(esplora.Close)
	p := writeConfig(t, fmt.Sprintf(`
defaults: {health_interval: 1h}
chains:
  - name: btc
    kind: bitcoin
    upstreams:
      - {name: esplora, url: %q}
`, esplora.URL+"/api"))
	m, err := NewManager(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	m.ProbeAll(t.Context())
	u := m.FindUpstream("btc", "esplora")
	if u.Protocol() != "rest" {
		t.Fatalf("protocol = %s, want rest", u.Protocol())
	}
	if h, _ := u.Height(); h != 870000 {
		t.Fatalf("height = %d", h)
	}
	rec := httptest.NewRecorder()
	PublicHandler(m).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "GET", "/btc/rest/tx/abc/status", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "confirmed") {
		t.Fatalf("rest: %d %s", rec.Code, rec.Body)
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" || !strings.Contains(rec.Header().Get("Content-Security-Policy"), "sandbox") {
		t.Fatalf("REST passthrough missing safety headers: %v", rec.Header())
	}
	rec = httptest.NewRecorder()
	PublicHandler(m).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "GET", "/btc/rest/../../secret", nil))
	if rec.Code == 200 {
		t.Fatal("path traversal not blocked")
	}
}

func TestAPIKeys(t *testing.T) {
	a := newFakeNode(t, 1)
	p := writeConfig(t, fmt.Sprintf(`
server: {api_keys: [secret]}
defaults: {health_interval: 1h}
chains:
  - {name: eth, kind: evm, upstreams: [{name: a, url: %q}]}
`, a.srv.URL))
	m, err := NewManager(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	h := PublicHandler(m)
	if code, _ := call(t, h, `{"jsonrpc":"2.0","id":1,"method":"x"}`); code != 401 {
		t.Fatalf("code = %d, want 401", code)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), "POST", "/eth", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"x"}`))
	req.Header.Set("X-API-Key", "secret")
	h.ServeHTTP(rec, req)
	if rec.Code == 401 {
		t.Fatal("valid key rejected")
	}
}
