// Package metrics exposes Prometheus metrics.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

var (
	// Requests counts upstream round trips by outcome.
	Requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "coinproxy_upstream_requests_total",
		Help: "Upstream round trips by outcome.",
	}, []string{"chain", "upstream", "outcome"})

	// Latency observes upstream round-trip latency.
	Latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "coinproxy_upstream_latency_seconds",
		Help:    "Upstream round-trip latency.",
		Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
	}, []string{"chain", "upstream"})

	// ClientRequests counts client calls (batch items counted individually).
	ClientRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "coinproxy_client_calls_total",
		Help: "Client calls by result (ok, error, no_upstream).",
	}, []string{"chain", "result"})

	// CacheRequests counts cache lookups by result (hit, miss).
	CacheRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "coinproxy_cache_requests_total",
		Help: "Response cache lookups by result.",
	}, []string{"chain", "result"})

	// Broadcasts counts broadcast fan-outs by result.
	Broadcasts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "coinproxy_broadcasts_total",
		Help: "Transaction broadcasts by result (ok, rejected, failed, no_upstream).",
	}, []string{"chain", "result"})

	// RESTUpstream counts REST round trips per route template, for
	// per-endpoint cost attribution (utxo vs history vs tx).
	RESTUpstream = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "coinproxy_rest_upstream_requests_total",
		Help: "REST round trips by upstream, route template and outcome. Unseen routes are labelled \"other\".",
	}, []string{"chain", "upstream", "path", "outcome"})

	// RESTClient counts client REST requests per route template and cache state.
	RESTClient = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "coinproxy_rest_client_requests_total",
		Help: "Client REST requests by route template and cache state (hit, miss, none).",
	}, []string{"chain", "path", "cache"})

	// Registry holds all metrics plus collectors registered at startup.
	Registry = prometheus.NewRegistry()
)

func init() {
	Registry.MustRegister(Requests, Latency, ClientRequests, CacheRequests, Broadcasts, RESTUpstream, RESTClient,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
}
