// Command chaosnode is an e2e helper: an upstream whose failures can be
// switched on and off at runtime through POST /__chaos.
//
// It either reverse-proxies to a real node (CHAOS_TARGET) or, with
// CHAOS_FAKE=solana, answers a minimal Solana JSON-RPC API itself.
package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type chaos struct {
	Mode        string   `json:"mode"`        // ok | fail | ratelimit | hang | quota | status
	Status      int      `json:"status"`      // HTTP status for mode "status"
	RetryAfter  int      `json:"retry_after"` // seconds, for ratelimit
	DelayMs     int      `json:"delay_ms"`
	Unsupported []string `json:"unsupported"`
	NoBatch     bool     `json:"no_batch"`
}

type server struct {
	mu      sync.RWMutex
	c       chaos
	calls   atomic.Int64
	proxy   *httputil.ReverseProxy
	genesis string
	start   time.Time
}

func main() {
	s := &server{c: chaos{Mode: "ok"}, genesis: os.Getenv("CHAOS_GENESIS"), start: time.Now()}
	if t := os.Getenv("CHAOS_TARGET"); t != "" {
		u, err := url.Parse(t)
		if err != nil {
			log.Fatal(err)
		}
		s.proxy = httputil.NewSingleHostReverseProxy(u) //nolint:gosec // G704: test helper; target comes from the operator's env
	}
	addr := os.Getenv("CHAOS_LISTEN")
	if addr == "" {
		addr = ":8545"
	}
	srv := &http.Server{Addr: addr, Handler: s, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/__chaos" {
		s.control(w, r)
		return
	}
	s.calls.Add(1)
	s.mu.RLock()
	c := s.c
	s.mu.RUnlock()

	if c.DelayMs > 0 {
		time.Sleep(time.Duration(c.DelayMs) * time.Millisecond)
	}
	switch c.Mode {
	case "fail":
		http.Error(w, "chaos: injected failure", http.StatusBadGateway)
		return
	case "ratelimit":
		w.Header().Set("Retry-After", strconv.Itoa(c.RetryAfter))
		http.Error(w, "chaos: too many requests", http.StatusTooManyRequests)
		return
	case "hang":
		<-r.Context().Done()
		return
	case "status":
		http.Error(w, "chaos: invalid address", c.Status)
		return
	case "quota":
		writeJSON(w, map[string]any{"jsonrpc": "2.0", "id": 1, "error": map[string]any{"code": -32003, "message": "daily request limit reached"}})
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	reqs, batch := parse(body)
	if batch && c.NoBatch {
		writeJSON(w, map[string]any{"jsonrpc": "2.0", "id": nil, "error": map[string]any{"code": -32600, "message": "batch requests are not supported"}})
		return
	}
	for _, q := range reqs {
		for _, m := range c.Unsupported {
			if q.Method == m {
				// Only single calls are rewritten; good enough for tests.
				writeJSON(w, map[string]any{"jsonrpc": "2.0", "id": q.ID, "error": map[string]any{"code": -32601, "message": "the method " + m + " does not exist/is not available"}})
				return
			}
		}
	}
	if s.proxy != nil {
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
		s.proxy.ServeHTTP(w, r)
		return
	}
	s.fakeSolana(w, reqs, batch)
}

type rpcReq struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
}

func parse(b []byte) ([]rpcReq, bool) {
	var many []rpcReq
	if json.Unmarshal(b, &many) == nil {
		return many, true
	}
	var one rpcReq
	_ = json.Unmarshal(b, &one)
	return []rpcReq{one}, false
}

func (s *server) fakeSolana(w http.ResponseWriter, reqs []rpcReq, batch bool) {
	slot := 1000 + int64(time.Since(s.start)/(400*time.Millisecond))
	out := make([]map[string]any, 0, len(reqs))
	for _, q := range reqs {
		resp := map[string]any{"jsonrpc": "2.0", "id": q.ID}
		switch q.Method {
		case "getSlot":
			resp["result"] = slot
		case "getGenesisHash":
			resp["result"] = s.genesis
		case "getHealth":
			resp["result"] = "ok"
		case "getVersion":
			resp["result"] = map[string]any{"solana-core": "chaos"}
		default:
			resp["error"] = map[string]any{"code": -32601, "message": "Method not found"}
		}
		out = append(out, resp)
	}
	if batch {
		writeJSON(w, out)
		return
	}
	writeJSON(w, out[0])
}

func (s *server) control(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.mu.RLock()
		defer s.mu.RUnlock()
		writeJSON(w, map[string]any{"chaos": s.c, "calls": s.calls.Load()})
	case http.MethodPost:
		var c chaos
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if c.Mode == "" {
			c.Mode = "ok"
		}
		s.mu.Lock()
		s.c = c
		s.mu.Unlock()
		log.Printf("chaos set: %+v", c)
		writeJSON(w, c)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
