package proxy

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"gopkg.in/yaml.v3"

	"github.com/lictl/coin-proxy/internal/config"
	"github.com/lictl/coin-proxy/internal/jsonrpc"
	"github.com/lictl/coin-proxy/internal/metrics"
	"github.com/lictl/coin-proxy/internal/upstream"
)

// PublicHandler serves client traffic:
//
//	POST /{chain}                JSON-RPC (single or batch)
//	ANY  /{chain}/rest/{path...} REST passthrough (e.g. Esplora)
//	GET  /healthz                liveness + per-chain healthy upstream count
func PublicHandler(m *Manager) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		now := time.Now()
		out := map[string]int{}
		for _, rt := range m.Routers() {
			n := 0
			for _, u := range rt.Upstreams() {
				if s := u.State(now); s == "healthy" {
					n++
				}
			}
			out[rt.Name] = n
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "healthy_upstreams": out})
	})
	mux.HandleFunc("POST /{chain}", func(w http.ResponseWriter, r *http.Request) { serveJSONRPC(m, w, r) })
	mux.HandleFunc("POST /{chain}/{$}", func(w http.ResponseWriter, r *http.Request) { serveJSONRPC(m, w, r) })
	mux.HandleFunc("/{chain}/rest/{path...}", func(w http.ResponseWriter, r *http.Request) { serveREST(m, w, r) })
	mux.HandleFunc("POST /{chain}/broadcast", func(w http.ResponseWriter, r *http.Request) { serveBroadcast(m, w, r) })
	return withMiddleware(m, mux)
}

func withMiddleware(m *Manager, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cfg := m.Config()
		if cfg.Server.CORS {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		if r.URL.Path != "/healthz" && len(cfg.Server.APIKeys) > 0 && !validKey(r, cfg.Server.APIKeys) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing or invalid API key"})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, cfg.Server.MaxBodyBytes)
		next.ServeHTTP(w, r)
	})
}

func validKey(r *http.Request, keys []string) bool {
	got := r.Header.Get("X-API-Key")
	if got == "" {
		got, _ = strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	}
	if got == "" {
		return false
	}
	for _, k := range keys {
		if k != "" && subtle.ConstantTimeCompare([]byte(got), []byte(k)) == 1 {
			return true
		}
	}
	return false
}

func serveJSONRPC(m *Manager, w http.ResponseWriter, r *http.Request) {
	rt := m.Router(r.PathValue("chain"))
	if rt == nil {
		http.NotFound(w, r)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeRaw(w, http.StatusRequestEntityTooLarge, jsonrpc.ErrorResponse(nil, jsonrpc.CodeInvalidRequest, "request too large"))
			return
		}
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), m.Config().Server.RequestTimeout)
	defer cancel()
	out, info := rt.HandleJSONRPC(ctx, body)
	if info.Cache != "" {
		w.Header().Set("X-Cache", info.Cache)
	}
	if out == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeRaw(w, http.StatusOK, out)
}

func serveREST(m *Manager, w http.ResponseWriter, r *http.Request) {
	rt := m.Router(r.PathValue("chain"))
	if rt == nil {
		http.NotFound(w, r)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), m.Config().Server.RequestTimeout)
	defer cancel()
	status, hdr, rb := rt.HandleREST(ctx, r.Method, r.PathValue("path"), r.URL.RawQuery, body, r.Header.Get("Content-Type"))
	if status == 499 {
		return
	}
	for _, k := range []string{"Content-Type", "Cache-Control", "ETag", "Last-Modified", "X-Cache", "X-Upstream"} {
		if v := hdr.Get(k); v != "" {
			w.Header().Set(k, v)
		}
	}
	// Upstream bytes are relayed verbatim: forbid browsers from sniffing
	// or rendering them as active content on the proxy's origin.
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	w.WriteHeader(status)
	_, _ = w.Write(rb) //nolint:gosec // G705: relayed API data, served with nosniff + sandbox CSP
}

// serveBroadcast accepts a raw transaction as the body (hex for bitcoin
// and evm; base64, or base58 with ?encoding=base58, for solana), or JSON
// {"tx": "...", "encoding": "..."}.
func serveBroadcast(m *Manager, w http.ResponseWriter, r *http.Request) {
	rt := m.Router(r.PathValue("chain"))
	if rt == nil {
		http.NotFound(w, r)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request too large"})
		return
	}
	tx, encoding := strings.TrimSpace(string(body)), r.URL.Query().Get("encoding")
	if strings.HasPrefix(tx, "{") {
		var req struct {
			Tx       string `json:"tx"`
			Encoding string `json:"encoding"`
		}
		if err := json.Unmarshal(body, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
			return
		}
		tx = req.Tx
		if req.Encoding != "" {
			encoding = req.Encoding
		}
	}
	if tx == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty transaction"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), m.Config().Server.RequestTimeout)
	defer cancel()
	res := rt.Broadcast(ctx, tx, encoding, nil)
	if res.Upstream != "" {
		w.Header().Set("X-Upstream", res.Upstream)
	}
	writeJSON(w, res.Status, res)
}

// AdminHandler serves operations endpoints:
//
//	GET    /metrics
//	GET    /admin/status
//	GET    /admin/config                                   (secrets in URLs redacted)
//	POST   /admin/reload
//	POST   /admin/cache/flush                              ?chain=name (default: all)
//	POST   /admin/chains/{chain}/upstreams                 body: upstream config (JSON or YAML)
//	DELETE /admin/chains/{chain}/upstreams/{name}
//	POST   /admin/chains/{chain}/upstreams/{name}/{action} action: enable|disable|reset
func AdminHandler(m *Manager) http.Handler {
	registerCollector(m)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /admin/status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, status(m))
	})
	mux.HandleFunc("GET /admin/config", func(w http.ResponseWriter, _ *http.Request) {
		cfg := cloneConfig(m.Config())
		for i := range cfg.Chains {
			for j := range cfg.Chains[i].Upstreams {
				u := &cfg.Chains[i].Upstreams[j]
				u.URL = config.RedactURL(u.URL)
				for k := range u.Headers {
					u.Headers[k] = "…"
				}
			}
		}
		writeJSON(w, http.StatusOK, cfg)
	})
	mux.HandleFunc("POST /admin/reload", func(w http.ResponseWriter, _ *http.Request) {
		if err := m.Reload(); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "reloaded"})
	})
	mux.HandleFunc("POST /admin/cache/flush", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Query().Get("chain")
		n := 0
		for _, rt := range m.Routers() {
			if name == "" || rt.Name == name {
				rt.FlushCache()
				n++
			}
		}
		if n == 0 {
			adminResult(w, errNotFound)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "flushed", "chains": n})
	})
	mux.HandleFunc("POST /admin/chains/{chain}/upstreams", func(w http.ResponseWriter, r *http.Request) {
		// YAML decoder: accepts JSON or YAML, and durations like "10s".
		var uc config.Upstream
		dec := yaml.NewDecoder(io.LimitReader(r.Body, 1<<20))
		dec.KnownFields(true)
		if err := dec.Decode(&uc); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		adminResult(w, m.AddUpstream(r.PathValue("chain"), uc))
	})
	mux.HandleFunc("DELETE /admin/chains/{chain}/upstreams/{name}", func(w http.ResponseWriter, r *http.Request) {
		adminResult(w, m.RemoveUpstream(r.PathValue("chain"), r.PathValue("name")))
	})
	mux.HandleFunc("POST /admin/chains/{chain}/upstreams/{name}/{action}", func(w http.ResponseWriter, r *http.Request) {
		u := m.FindUpstream(r.PathValue("chain"), r.PathValue("name"))
		if u == nil {
			adminResult(w, errNotFound)
			return
		}
		switch r.PathValue("action") {
		case "enable":
			u.SetAdminDisabled(false)
		case "disable":
			u.SetAdminDisabled(true)
		case "reset":
			u.Reset()
		default:
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "action must be enable, disable or reset"})
			return
		}
		adminResult(w, nil)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tok := m.Config().Admin.Token; tok != "" {
			got, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if subtle.ConstantTimeCompare([]byte(got), []byte(tok)) != 1 {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

func adminResult(w http.ResponseWriter, err error) {
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	case errors.Is(err, errNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
}

// ChainStatus is the admin view of a chain.
type ChainStatus struct {
	Name      string            `json:"name"`
	Kind      string            `json:"kind"`
	Head      uint64            `json:"head"`
	Cache     *CacheStatus      `json:"cache,omitempty"`
	Upstreams []upstream.Status `json:"upstreams"`
}

// CacheStatus is the admin view of a chain's cache.
type CacheStatus struct {
	Entries int   `json:"entries"`
	Bytes   int64 `json:"bytes"`
}

func status(m *Manager) []ChainStatus {
	now := time.Now()
	routers := m.Routers()
	out := make([]ChainStatus, 0, len(routers))
	for _, r := range routers {
		cs := ChainStatus{Name: r.Name, Kind: r.Cfg.Kind, Head: r.head(now)}
		if r.cache != nil {
			n, b := r.cache.Stats()
			cs.Cache = &CacheStatus{Entries: n, Bytes: b}
		}
		for _, u := range r.Upstreams() {
			cs.Upstreams = append(cs.Upstreams, u.Snapshot(now))
		}
		out = append(out, cs)
	}
	return out
}

// collector exports live upstream gauges of the most recent manager.
type collector struct{ m atomic.Pointer[Manager] }

var (
	theCollector  collector
	collectorOnce sync.Once
)

func registerCollector(m *Manager) {
	theCollector.m.Store(m)
	collectorOnce.Do(func() { metrics.Registry.MustRegister(&theCollector) })
}

var (
	descUp     = prometheus.NewDesc("coinproxy_upstream_up", "1 if the upstream is currently selectable.", []string{"chain", "upstream", "state"}, nil)
	descHeight = prometheus.NewDesc("coinproxy_upstream_height", "Last observed head height/slot.", []string{"chain", "upstream"}, nil)
	descRPS    = prometheus.NewDesc("coinproxy_upstream_rate_limit_rps", "Current adaptive rate limit (-1 = unlimited).", []string{"chain", "upstream"}, nil)
	descQUsed  = prometheus.NewDesc("coinproxy_upstream_quota_used", "Calls counted in the current quota window.", []string{"chain", "upstream"}, nil)
	descQLeft  = prometheus.NewDesc("coinproxy_upstream_quota_remaining", "Calls left in the current window (only with quota.calls).", []string{"chain", "upstream"}, nil)
	descCacheB = prometheus.NewDesc("coinproxy_cache_bytes", "Bytes held by the response cache.", []string{"chain"}, nil)
	descCacheN = prometheus.NewDesc("coinproxy_cache_entries", "Entries in the response cache.", []string{"chain"}, nil)
)

func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- descUp
	ch <- descHeight
	ch <- descRPS
	ch <- descQUsed
	ch <- descQLeft
	ch <- descCacheB
	ch <- descCacheN
}

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	now := time.Now()
	m := c.m.Load()
	if m == nil {
		return
	}
	for _, r := range m.Routers() {
		for _, u := range r.Upstreams() {
			st := u.State(now)
			v := 0.0
			if st == "healthy" {
				v = 1
			}
			ch <- prometheus.MustNewConstMetric(descUp, prometheus.GaugeValue, v, r.Name, u.Name, st)
			h, _ := u.Height()
			ch <- prometheus.MustNewConstMetric(descHeight, prometheus.GaugeValue, float64(h), r.Name, u.Name)
			ch <- prometheus.MustNewConstMetric(descRPS, prometheus.GaugeValue, u.EffectiveRPS(), r.Name, u.Name)
			q := u.QuotaSnapshot(now)
			ch <- prometheus.MustNewConstMetric(descQUsed, prometheus.GaugeValue, float64(q.Used), r.Name, u.Name)
			if q.Remaining != nil {
				ch <- prometheus.MustNewConstMetric(descQLeft, prometheus.GaugeValue, float64(*q.Remaining), r.Name, u.Name)
			}
		}
		if r.cache != nil {
			n, b := r.cache.Stats()
			ch <- prometheus.MustNewConstMetric(descCacheB, prometheus.GaugeValue, float64(b), r.Name)
			ch <- prometheus.MustNewConstMetric(descCacheN, prometheus.GaugeValue, float64(n), r.Name)
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	b, _ := json.MarshalIndent(v, "", "  ")
	writeRaw(w, status, b)
}

func writeRaw(w http.ResponseWriter, status int, b []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}
