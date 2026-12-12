package proxy

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lictl/coin-proxy/internal/jsonrpc"
)

func managerFromYAML(t *testing.T, yaml string) *Manager {
	t.Helper()
	m, err := NewManager(t.Context(), writeConfig(t, yaml))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	m.ProbeAll(t.Context())
	return m
}

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "GET", path, nil))
	return rec
}

func postTo(t *testing.T, h http.Handler, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "POST", path, strings.NewReader(body)))
	return rec
}

func result(req jsonrpc.Request, v any) []byte {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": v})
	return b
}

func rpcErr(req jsonrpc.Request, code int, msg string) []byte {
	return jsonrpc.ErrorResponse(req.ID, code, msg)
}

// esplora is a fake Esplora server with per-path counters.
type esplora struct {
	srv   *httptest.Server
	mu    sync.Mutex
	hits  map[string]int
	route func(w http.ResponseWriter, r *http.Request) bool
}

func newEsplora(t *testing.T, route func(w http.ResponseWriter, r *http.Request) bool) *esplora {
	e := &esplora{hits: map[string]int{}, route: route}
	e.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e.mu.Lock()
		e.hits[r.URL.Path]++
		e.mu.Unlock()
		if r.URL.Path == "/blocks/tip/height" {
			_, _ = fmt.Fprint(w, esploraTip)
			return
		}
		if e.route != nil && e.route(w, r) {
			return
		}
		http.Error(w, "not found", 404)
	}))
	t.Cleanup(e.srv.Close)
	return e
}

func (e *esplora) count(p string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.hits[p]
}

const (
	esploraTip    = 870000
	txConfirmed   = "aa00000000000000000000000000000000000000000000000000000000000001"
	txUnconfirmed = "aa00000000000000000000000000000000000000000000000000000000000002"
	txShallow     = "aa00000000000000000000000000000000000000000000000000000000000003"
	blockHash     = "bb00000000000000000000000000000000000000000000000000000000000001"
)

func esploraRoutes(w http.ResponseWriter, r *http.Request) bool {
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/tx/" + txConfirmed:
		_, _ = fmt.Fprint(w, `{"txid":"`+txConfirmed+`","status":{"confirmed":true,"block_height":800000}}`)
	case "/tx/" + txUnconfirmed:
		_, _ = fmt.Fprint(w, `{"txid":"`+txUnconfirmed+`","status":{"confirmed":false}}`)
	case "/tx/" + txShallow:
		_, _ = fmt.Fprint(w, `{"txid":"`+txShallow+`","status":{"confirmed":true,"block_height":869999}}`)
	case "/block/" + blockHash, "/block/" + blockHash + "/status":
		_, _ = fmt.Fprint(w, `{"id":"`+blockHash+`"}`)
	case "/address/bc1qxyz/txs":
		_, _ = fmt.Fprint(w, `[]`)
	default:
		return false
	}
	return true
}

func TestRESTCacheRules(t *testing.T) {
	e := newEsplora(t, esploraRoutes)
	m := managerFromYAML(t, fmt.Sprintf(`
defaults: {health_interval: 1h}
chains:
  - name: btc
    kind: bitcoin
    cache: {enabled: true}
    upstreams: [{name: e, url: %q}]
`, e.srv.URL))
	h := PublicHandler(m)

	cases := []struct {
		path   string
		cached bool
	}{
		{"/tx/" + txConfirmed, true},    // deep confirmation: final
		{"/tx/" + txUnconfirmed, false}, // status will change
		{"/tx/" + txShallow, false},     // 1 block deep: reorg-able
		{"/block/" + blockHash, true},   // content addressed
		{"/block/" + blockHash + "/status", false},
		{"/address/bc1qxyz/txs", false}, // address_ttl defaults to off
	}
	for _, c := range cases {
		first := get(t, h, "/btc/rest"+c.path)
		second := get(t, h, "/btc/rest"+c.path)
		if first.Code != 200 || second.Code != 200 {
			t.Fatalf("%s: %d/%d", c.path, first.Code, second.Code)
		}
		wantSecond, wantHits := "miss", 2
		if c.cached {
			wantSecond, wantHits = "hit", 1
		}
		if got := second.Header().Get("X-Cache"); c.cached && got != wantSecond {
			t.Errorf("%s: second X-Cache = %q, want %q", c.path, got, wantSecond)
		}
		if n := e.count(c.path); n != wantHits {
			t.Errorf("%s: upstream hit %d times, want %d", c.path, n, wantHits)
		}
		if second.Body.String() != first.Body.String() || second.Header().Get("Content-Type") != "application/json" {
			t.Errorf("%s: cached answer differs", c.path)
		}
	}

	rec := httptest.NewRecorder()
	AdminHandler(m).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "POST", "/admin/cache/flush", nil))
	if rec.Code != 200 {
		t.Fatalf("flush: %d", rec.Code)
	}
	get(t, h, "/btc/rest/tx/"+txConfirmed)
	if n := e.count("/tx/" + txConfirmed); n != 2 {
		t.Fatalf("flush did not clear the cache (%d upstream hits)", n)
	}
}

func TestRPCCacheAndSingleflight(t *testing.T) {
	a := newFakeNode(t, 1)
	a.height.Store(1000)
	a.setAnswer("eth_getBlockByHash", func(r jsonrpc.Request) []byte { return result(r, map[string]any{"number": "0x10"}) })
	a.setAnswer("eth_getBlockByNumber", func(r jsonrpc.Request) []byte { return result(r, map[string]any{"number": "0x10"}) })
	a.setAnswer("eth_getTransactionReceipt", func(r jsonrpc.Request) []byte {
		var p []string
		_ = json.Unmarshal(r.Params, &p)
		if p[0] == "0xnew" {
			return result(r, map[string]any{"blockNumber": "0x3e8"}) // at head
		}
		return result(r, map[string]any{"blockNumber": "0x10"})
	})
	m := managerFromYAML(t, fmt.Sprintf(`
defaults: {health_interval: 1h}
chains:
  - name: eth
    kind: evm
    cache: {enabled: true}
    upstreams: [{name: a, url: %q, probe_methods: false}]
`, a.srv.URL))
	h := PublicHandler(m)
	call := func(id int, method, params string) *httptest.ResponseRecorder {
		return postTo(t, h, "/eth", fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":%s}`, id, method, params))
	}

	// Identical concurrent misses share one upstream call.
	a.set(func(f *fakeNode) { f.delay = 100 * time.Millisecond })
	var wg sync.WaitGroup
	var bad atomic.Int32
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := call(i, "eth_getBlockByHash", `["0xabc", false]`)
			if !strings.Contains(rec.Body.String(), fmt.Sprintf(`"id":%d`, i)) {
				bad.Add(1)
			}
		}()
	}
	wg.Wait()
	a.set(func(f *fakeNode) { f.delay = 0 })
	if bad.Load() > 0 {
		t.Fatal("shared answers carried the wrong id")
	}
	if n := a.count("eth_getBlockByHash"); n != 1 {
		t.Fatalf("upstream called %d times for one block", n)
	}
	if rec := call(99, "eth_getBlockByHash", `["0xabc",false]`); rec.Header().Get("X-Cache") != "hit" {
		t.Fatalf("canonical params not matched: X-Cache %q", rec.Header().Get("X-Cache"))
	}

	// Tags and shallow data are never cached.
	call(1, "eth_getBlockByNumber", `["latest", false]`)
	call(2, "eth_getBlockByNumber", `["latest", false]`)
	if n := a.count("eth_getBlockByNumber"); n != 2 {
		t.Fatalf("'latest' was cached (%d calls)", n)
	}
	call(1, "eth_getTransactionReceipt", `["0xnew"]`)
	call(2, "eth_getTransactionReceipt", `["0xnew"]`)
	call(3, "eth_getTransactionReceipt", `["0xold"]`)
	call(4, "eth_getTransactionReceipt", `["0xold"]`)
	if n := a.count("eth_getTransactionReceipt"); n != 3 {
		t.Fatalf("receipt caching wrong: %d upstream calls, want 3", n)
	}

	// A batch mixing a cached and an uncached item.
	rec := postTo(t, h, "/eth", `[{"jsonrpc":"2.0","id":"c","method":"eth_getBlockByHash","params":["0xabc",false]},{"jsonrpc":"2.0","id":"u","method":"eth_blockNumber"}]`)
	var arr []map[string]any
	if json.Unmarshal(rec.Body.Bytes(), &arr) != nil || len(arr) != 2 || a.count("eth_getBlockByHash") != 1 {
		t.Fatalf("batch: %s (block calls %d)", rec.Body, a.count("eth_getBlockByHash"))
	}
}

func TestRPCCacheBitcoinDialect(t *testing.T) {
	core := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req jsonrpc.Request
		_ = json.NewDecoder(r.Body).Decode(&req)
		var res any
		switch req.Method {
		case "getblockcount":
			res = 870000
		case "getblockhash":
			res = "00ab"
		case "getrawtransaction":
			res = "0200"
		default:
			res = nil
		}
		b, _ := json.Marshal(map[string]any{"result": res, "error": nil, "id": req.ID})
		_, _ = w.Write(b)
	}))
	t.Cleanup(core.Close)
	m := managerFromYAML(t, fmt.Sprintf(`
defaults: {health_interval: 1h}
chains:
  - name: btc
    kind: bitcoin
    cache: {enabled: true}
    upstreams: [{name: core, url: %q, probe_methods: false, batch: "false"}]
`, core.URL))
	h := PublicHandler(m)
	for range 2 {
		postTo(t, h, "/btc", `{"jsonrpc":"1.0","id":"x","method":"getblockhash","params":[100]}`)
	}
	rec := postTo(t, h, "/btc", `{"jsonrpc":"1.0","id":"y","method":"getblockhash","params":[100]}`)
	if rec.Header().Get("X-Cache") != "hit" || !strings.Contains(rec.Body.String(), `"error":null`) || !strings.Contains(rec.Body.String(), `"id":"y"`) {
		t.Fatalf("1.0 cached answer: %s %v", rec.Body, rec.Header())
	}
	// Near the tip: not cached.
	postTo(t, h, "/btc", `{"jsonrpc":"1.0","id":1,"method":"getblockhash","params":[869999]}`)
	if rec := postTo(t, h, "/btc", `{"jsonrpc":"1.0","id":1,"method":"getblockhash","params":[869999]}`); rec.Header().Get("X-Cache") == "hit" {
		t.Fatal("shallow block hash cached")
	}
	// Verbose tx output has confirmations: never cached.
	postTo(t, h, "/btc", `{"jsonrpc":"1.0","id":1,"method":"getrawtransaction","params":["ab", true]}`)
	if rec := postTo(t, h, "/btc", `{"jsonrpc":"1.0","id":1,"method":"getrawtransaction","params":["ab", true]}`); rec.Header().Get("X-Cache") == "hit" {
		t.Fatal("verbose tx cached")
	}
}

func TestRetryOnStatusREST(t *testing.T) {
	picky := newEsplora(t, func(w http.ResponseWriter, r *http.Request) bool {
		if strings.HasPrefix(r.URL.Path, "/address/") {
			http.Error(w, "Invalid Bitcoin address", http.StatusBadRequest)
			return true
		}
		return false
	})
	good := newEsplora(t, func(w http.ResponseWriter, r *http.Request) bool {
		if strings.HasPrefix(r.URL.Path, "/address/") {
			_, _ = fmt.Fprint(w, `{"address":"ok"}`)
			return true
		}
		return false
	})
	m := managerFromYAML(t, fmt.Sprintf(`
defaults: {health_interval: 1h}
chains:
  - name: btc
    kind: bitcoin
    upstreams:
      - {name: picky, url: %q, priority: 0, retry_on_status: [400]}
      - {name: good, url: %q, priority: 1}
`, picky.srv.URL, good.srv.URL))
	h := PublicHandler(m)
	for range 5 {
		if rec := get(t, h, "/btc/rest/address/bc1ptaproot"); rec.Code != 200 {
			t.Fatalf("got %d %s", rec.Code, rec.Body)
		}
	}
	s := m.FindUpstream("btc", "picky").Snapshot(time.Now())
	if s.State != "healthy" || s.Rejections != 5 || s.ErrorRate != 0 {
		t.Fatalf("picky upstream status: %+v", s)
	}
	// Without retry_on_status a 400 is the answer.
	m2 := managerFromYAML(t, fmt.Sprintf(`
defaults: {health_interval: 1h}
chains:
  - {name: btc, kind: bitcoin, upstreams: [{name: picky, url: %q, priority: 0}, {name: good, url: %q, priority: 1}]}
`, picky.srv.URL, good.srv.URL))
	if rec := get(t, PublicHandler(m2), "/btc/rest/address/bc1ptaproot"); rec.Code != 400 {
		t.Fatalf("plain 400 was retried: %d", rec.Code)
	}
}

func TestQuotaExhaustionSkipsUpstream(t *testing.T) {
	a, b := newFakeNode(t, 1), newFakeNode(t, 1)
	m := newTestManager(t, a, b)
	h := PublicHandler(m)
	a.set(func(f *fakeNode) {
		f.answers["net_version"] = func(r jsonrpc.Request) []byte { return rpcErr(r, -32003, "daily request limit reached") }
	})
	for i := range 20 {
		_, out := call(t, h, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"net_version"}`, i))
		if !strings.Contains(out, b.srv.URL) {
			t.Fatalf("call %d: %s", i, out)
		}
	}
	if n := a.count("net_version"); n != 1 {
		t.Fatalf("exhausted upstream was asked %d times", n)
	}
	ua := m.FindUpstream("eth", "n0")
	if st := ua.State(time.Now()); st != "quota_exhausted" {
		t.Fatalf("state %s", st)
	}
	// Probes don't spend quota either.
	before := a.calls.Load()
	m.ProbeAll(t.Context())
	if a.calls.Load() != before {
		t.Fatal("probe sent to an exhausted upstream")
	}
}

func TestBroadcastFanout(t *testing.T) {
	const raw = "0x02f86c0180843b9aca00"
	accept := func(r jsonrpc.Request) []byte { return result(r, "0xhash-from-node") }
	reject := func(r jsonrpc.Request) []byte { return rpcErr(r, -32000, "nonce too low") }
	known := func(r jsonrpc.Request) []byte { return rpcErr(r, -32000, "already known") }
	a, b := newFakeNode(t, 1), newFakeNode(t, 1)
	m := managerFromYAML(t, fmt.Sprintf(`
defaults: {health_interval: 1h}
chains:
  - name: eth
    kind: evm
    broadcast: {intercept_rpc: true}
    upstreams: [{name: a, url: %q, probe_methods: false}, {name: b, url: %q, probe_methods: false}]
`, a.srv.URL, b.srv.URL))
	h := PublicHandler(m)
	decode := func(rec *httptest.ResponseRecorder) BroadcastResult {
		var r BroadcastResult
		_ = json.Unmarshal(rec.Body.Bytes(), &r)
		return r
	}

	a.setAnswer("eth_sendRawTransaction", reject)
	b.setAnswer("eth_sendRawTransaction", accept)
	rec := postTo(t, h, "/eth/broadcast", raw)
	r := decode(rec)
	if rec.Code != 200 || r.Upstream != "b" || r.TxID != "0xhash-from-node" || rec.Header().Get("X-Upstream") != "b" {
		t.Fatalf("one accepts: %d %s", rec.Code, rec.Body)
	}

	a.setAnswer("eth_sendRawTransaction", known)
	b.setAnswer("eth_sendRawTransaction", known)
	r = decode(postTo(t, h, "/eth/broadcast", raw))
	// keccak256 of the raw bytes, computed locally.
	if r.TxID == "" || !strings.HasPrefix(r.TxID, "0x") || len(r.TxID) != 66 || len(r.AlreadyKnown) == 0 {
		t.Fatalf("already known: %+v", r)
	}

	a.setAnswer("eth_sendRawTransaction", reject)
	b.setAnswer("eth_sendRawTransaction", reject)
	rec = postTo(t, h, "/eth/broadcast", `{"tx":"`+raw+`"}`)
	if r := decode(rec); rec.Code != 422 || len(r.Rejected) != 2 {
		t.Fatalf("all reject: %d %s", rec.Code, rec.Body)
	}

	// intercept_rpc: the JSON-RPC send method fans out too.
	a.setAnswer("eth_sendRawTransaction", accept)
	b.setAnswer("eth_sendRawTransaction", accept)
	beforeA, beforeB := a.count("eth_sendRawTransaction"), b.count("eth_sendRawTransaction")
	_, out := call(t, h, `{"jsonrpc":"2.0","id":5,"method":"eth_sendRawTransaction","params":["`+raw+`"]}`)
	if !strings.Contains(out, `"result":"0xhash-from-node"`) || !strings.Contains(out, `"id":5`) {
		t.Fatalf("intercepted call: %s", out)
	}
	deadline := time.Now().Add(2 * time.Second)
	for (a.count("eth_sendRawTransaction") == beforeA || b.count("eth_sendRawTransaction") == beforeB) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if a.count("eth_sendRawTransaction") == beforeA || b.count("eth_sendRawTransaction") == beforeB {
		t.Fatal("intercepted send did not reach every upstream")
	}
}

func TestBroadcastEsploraREST(t *testing.T) {
	var posted atomic.Int32
	e := newEsplora(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == "POST" && r.URL.Path == "/tx" {
			posted.Add(1)
			b, _ := io.ReadAll(r.Body)
			if string(b) != "0100" {
				http.Error(w, "bad body "+string(b), 400)
				return true
			}
			_, _ = fmt.Fprint(w, "txid-from-esplora")
			return true
		}
		return false
	})
	m := managerFromYAML(t, fmt.Sprintf(`
defaults: {health_interval: 1h}
chains:
  - {name: btc, kind: bitcoin, broadcast: {intercept_rpc: true}, upstreams: [{name: e, url: %q, retry_on_status: [400]}]}
`, e.srv.URL))
	rec := postTo(t, PublicHandler(m), "/btc/rest/tx", "0100")
	if rec.Code != 200 || rec.Body.String() != "txid-from-esplora" || posted.Load() != 1 {
		t.Fatalf("esplora broadcast: %d %s", rec.Code, rec.Body)
	}
	// A refused tx keeps the node's reason even with retry_on_status: [400].
	rec = postTo(t, PublicHandler(m), "/btc/broadcast", "ffff")
	if rec.Code != 422 || !strings.Contains(rec.Body.String(), "bad body ffff") {
		t.Fatalf("rejection reason lost: %d %s", rec.Code, rec.Body)
	}
}

func doMethod(t *testing.T, h http.Handler, method, path string) int {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), method, path, nil))
	return rec.Code
}

func adminGet(t *testing.T, m *Manager, path string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	AdminHandler(m).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "GET", path, nil))
	return rec.Code, rec.Body.String()
}
