// Package proxy routes client calls to upstreams and serves HTTP.
package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lictl/coin-proxy/internal/chain"
	"github.com/lictl/coin-proxy/internal/config"
	"github.com/lictl/coin-proxy/internal/jsonrpc"
	"github.com/lictl/coin-proxy/internal/metrics"
	"github.com/lictl/coin-proxy/internal/upstream"
)

var (
	errNoUpstream  = errors.New("no healthy upstream available for this call")
	errRateLimited = errors.New("all upstreams are rate limited")
)

// Router serves one chain.
type Router struct {
	Name     string
	Cfg      config.Chain
	Spec     *chain.Spec
	defaults config.Defaults
	ups      atomic.Pointer[[]*upstream.Upstream]
	cancel   context.CancelFunc
	done     chan struct{}
}

func newRouter(c config.Chain, d config.Defaults, ups []*upstream.Upstream) (*Router, error) {
	spec, err := chain.For(c.Kind)
	if err != nil {
		return nil, err
	}
	r := &Router{Name: c.Name, Cfg: c, Spec: spec, defaults: d}
	r.ups.Store(&ups)
	return r, nil
}

// Upstreams returns the current list (do not mutate).
func (r *Router) Upstreams() []*upstream.Upstream { return *r.ups.Load() }

func (r *Router) setUpstreams(ups []*upstream.Upstream) { r.ups.Store(&ups) }

// maxLag returns the allowed head lag.
func (r *Router) maxLag() uint64 {
	if r.Cfg.MaxBlockLag > 0 {
		return r.Cfg.MaxBlockLag
	}
	return r.Spec.DefaultMaxLag
}

// candidates returns usable upstreams for method, preferring those near
// the chain head. If every usable upstream is lagging, laggers are used
// rather than failing.
func (r *Router) candidates(method, proto string, tried map[*upstream.Upstream]bool, now time.Time) []*upstream.Upstream {
	ups := r.Upstreams()
	fresh := 3 * r.defaults.HealthInterval
	var head uint64
	for _, u := range ups {
		if h, at := u.Height(); now.Sub(at) < fresh && h > head {
			head = h
		}
	}
	var ok, lagging []*upstream.Upstream
	for _, u := range ups {
		if tried[u] || !u.Usable(method, proto, now) {
			continue
		}
		h, at := u.Height()
		if head > 0 && h > 0 && now.Sub(at) < fresh && head-min(h, head) > r.maxLag() {
			lagging = append(lagging, u)
			continue
		}
		ok = append(ok, u)
	}
	if len(ok) == 0 {
		return lagging
	}
	return ok
}

// order sorts candidates by priority tier, and within a tier by a weighted
// random draw on score (Efraimidis–Spirakis), so faster and healthier
// upstreams get proportionally more traffic.
func order(cands []*upstream.Upstream) []*upstream.Upstream {
	type keyed struct {
		u   *upstream.Upstream
		key float64
	}
	ks := make([]keyed, len(cands))
	for i, u := range cands {
		s := max(u.Score(), 1e-9)
		ks[i] = keyed{u, math.Pow(rand.Float64(), 1/s)} //nolint:gosec // load-balancing draw, not security sensitive
	}
	slices.SortFunc(ks, func(a, b keyed) int {
		if a.u.Cfg.Priority != b.u.Cfg.Priority {
			return a.u.Cfg.Priority - b.u.Cfg.Priority
		}
		switch {
		case a.key > b.key:
			return -1
		case a.key < b.key:
			return 1
		}
		return 0
	})
	out := make([]*upstream.Upstream, len(ks))
	for i, k := range ks {
		out[i] = k.u
	}
	return out
}

// pick chooses an upstream and starts an attempt on it.
func (r *Router) pick(ctx context.Context, method, proto string, cost int, tried map[*upstream.Upstream]bool, filter func(*upstream.Upstream) bool) (*upstream.Upstream, error) {
	now := time.Now()
	cands := r.candidates(method, proto, tried, now)
	if filter != nil {
		cands = slices.DeleteFunc(cands, func(u *upstream.Upstream) bool { return !filter(u) })
	}
	if len(cands) == 0 {
		return nil, errNoUpstream
	}
	var best *upstream.Upstream
	bestWait := time.Duration(math.MaxInt64)
	for _, u := range order(cands) {
		ok, wait := u.TakeToken(now, cost)
		if ok {
			if u.Begin(now) {
				return u, nil
			}
			continue
		}
		if wait < bestWait {
			best, bestWait = u, wait
		}
	}
	// Everyone is throttled locally: queue briefly on the soonest one.
	if best == nil || bestWait > r.defaults.MaxQueueWait {
		return nil, errRateLimited
	}
	wctx, cancel := context.WithTimeout(ctx, r.defaults.MaxQueueWait)
	defer cancel()
	if err := best.WaitToken(wctx, cost); err != nil {
		return nil, errRateLimited
	}
	if !best.Begin(time.Now()) {
		return nil, errNoUpstream
	}
	return best, nil
}

func observe(chainName string, u *upstream.Upstream, o upstream.Outcome, d time.Duration) {
	metrics.Requests.WithLabelValues(chainName, u.Name, o.Kind.String()).Inc()
	if o.Kind != upstream.Aborted {
		metrics.Latency.WithLabelValues(chainName, u.Name).Observe(d.Seconds())
	}
}

// callOne routes a single JSON-RPC item with retries across upstreams.
func (r *Router) callOne(ctx context.Context, it jsonrpc.Item, tried map[*upstream.Upstream]bool) []byte {
	if it.Req.Method == "" {
		return jsonrpc.ErrorResponse(it.Req.ID, jsonrpc.CodeInvalidRequest, "invalid request")
	}
	if tried == nil {
		tried = map[*upstream.Upstream]bool{}
	}
	var last []byte
	var lastErr error
	for range r.Cfg.MaxAttempts {
		u, err := r.pick(ctx, it.Req.Method, upstream.ProtoJSONRPC, 1, tried, nil)
		if err != nil {
			// Keep the more useful upstream error if one was already seen.
			if lastErr == nil || errors.Is(err, errRateLimited) {
				lastErr = err
			}
			break
		}
		tried[u] = true
		start := time.Now()
		status, body, hdr, err := u.PostJSON(ctx, it.Raw)
		o, resp := upstream.ClassifyJSONRPC(r.Spec, status, body, hdr, err, ctx.Err() != nil)
		d := time.Since(start)
		u.Report(it.Req.Method, o, d)
		observe(r.Name, u, o, d)
		switch o.Kind {
		case upstream.OK:
			if resp != nil && resp.Error == nil {
				u.ObserveHeight(it.Req.Method, resp.Result)
			}
			metrics.ClientRequests.WithLabelValues(r.Name, "ok").Inc()
			return body
		case upstream.Aborted:
			return nil
		case upstream.Unsupported, upstream.CannotServe, upstream.RateLimited:
			// A valid JSON-RPC error: return it if no upstream does better.
			if resp != nil {
				last = body
			}
		case upstream.Failure:
		}
		lastErr = fmt.Errorf("%s: %s", u.Name, o.Msg)
		if ctx.Err() != nil {
			return nil
		}
	}
	if last != nil {
		metrics.ClientRequests.WithLabelValues(r.Name, "error").Inc()
		return last
	}
	metrics.ClientRequests.WithLabelValues(r.Name, "no_upstream").Inc()
	code, msg := jsonrpc.CodeNoUpstream, errNoUpstream.Error()
	if errors.Is(lastErr, errRateLimited) {
		code, msg = jsonrpc.CodeRateLimited, errRateLimited.Error()
	} else if lastErr != nil && !errors.Is(lastErr, errNoUpstream) {
		msg = "all upstream attempts failed; last: " + lastErr.Error()
	}
	return jsonrpc.ErrorResponse(it.Req.ID, code, msg)
}

// HandleJSONRPC serves a single call or a batch. A nil result means no
// response body is due (notifications only, or client gone).
func (r *Router) HandleJSONRPC(ctx context.Context, body []byte) []byte {
	items, batch, err := jsonrpc.ParseBody(body)
	if err != nil {
		if errors.Is(err, jsonrpc.ErrEmptyBatch) {
			return jsonrpc.ErrorResponse(nil, jsonrpc.CodeInvalidRequest, "empty batch")
		}
		return jsonrpc.ErrorResponse(nil, jsonrpc.CodeParseError, "parse error")
	}
	if !batch {
		out := r.callOne(ctx, items[0], nil)
		if items[0].Req.IsNotification() {
			return nil
		}
		return out
	}
	return r.handleBatch(ctx, items)
}

func (r *Router) handleBatch(ctx context.Context, items []jsonrpc.Item) []byte {
	results := make([][]byte, len(items))
	pending := make([]int, 0, len(items))
	for i := range items {
		pending = append(pending, i)
	}

	// Try to forward the whole batch to one batch-capable upstream.
	if done := r.tryBatchPassthrough(ctx, items, results); done != nil {
		pending = pending[:0]
		for i := range items {
			if !done[i] {
				pending = append(pending, i)
			}
		}
	}

	// Remaining items: individually, in parallel.
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for _, i := range pending {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			results[i] = r.callOne(ctx, items[i], nil)
		}(i)
	}
	wg.Wait()

	var buf bytes.Buffer
	buf.WriteByte('[')
	n := 0
	for i, res := range results {
		if items[i].Req.IsNotification() && items[i].Req.Method != "" || res == nil {
			continue
		}
		if n > 0 {
			buf.WriteByte(',')
		}
		buf.Write(res)
		n++
	}
	buf.WriteByte(']')
	if n == 0 {
		return nil
	}
	return buf.Bytes()
}

// tryBatchPassthrough returns which items got a final answer, or nil if no
// passthrough happened.
func (r *Router) tryBatchPassthrough(ctx context.Context, items []jsonrpc.Item, results [][]byte) []bool {
	idx := map[string]int{}
	for i, it := range items {
		if it.Req.Method == "" || it.Req.IsNotification() {
			return nil
		}
		k := jsonrpc.IDKey(it.Req.ID)
		if _, dup := idx[k]; dup {
			return nil
		}
		idx[k] = i
	}
	filter := func(u *upstream.Upstream) bool {
		if !u.SupportsBatch() || len(items) > u.Cfg.MaxBatch {
			return false
		}
		now := time.Now()
		for _, it := range items {
			if !u.Usable(it.Req.Method, upstream.ProtoJSONRPC, now) {
				return false
			}
		}
		return true
	}
	u, err := r.pick(ctx, items[0].Req.Method, upstream.ProtoJSONRPC, len(items), nil, filter)
	if err != nil {
		return nil
	}
	raws := make([]json.RawMessage, len(items))
	for i, it := range items {
		raws[i] = it.Raw
	}
	body, _ := json.Marshal(raws)
	start := time.Now()
	status, resp, hdr, err := u.PostJSON(ctx, body)
	d := time.Since(start)
	o, final := upstream.ClassifyHTTP(status, hdr, err, ctx.Err() != nil)
	if !final {
		o = upstream.Outcome{Kind: upstream.OK, Status: status}
	}
	arr, isArr := jsonrpc.ParseBatchResponse(resp)
	if !final && !isArr {
		if _, ok := jsonrpc.ParseResponse(resp); ok && status < 500 {
			// A single error object for the whole batch: no batch support.
			u.SetBatchSupport(false)
		} else {
			o = upstream.Outcome{Kind: upstream.Failure, Status: status, Msg: fmt.Sprintf("batch: http %d", status)}
		}
	}
	u.Report("", o, d)
	observe(r.Name, u, o, d)
	if o.Kind != upstream.OK || !isArr {
		return nil
	}

	done := make([]bool, len(items))
	for _, raw := range arr {
		pr, ok := jsonrpc.ParseResponse(raw)
		if !ok {
			continue
		}
		i, ok := idx[jsonrpc.IDKey(pr.ID)]
		if !ok || done[i] {
			continue
		}
		method := items[i].Req.Method
		switch upstream.ClassifyRPCError(r.Spec, pr.Error) {
		case upstream.OK:
			results[i], done[i] = raw, true
			metrics.ClientRequests.WithLabelValues(r.Name, "ok").Inc()
			if pr.Error == nil {
				u.ObserveHeight(method, pr.Result)
			}
		case upstream.Unsupported:
			u.MarkUnsupported(method, pr.Error.Message)
		case upstream.RateLimited, upstream.CannotServe, upstream.Failure, upstream.Aborted:
			// Left to the per-item path, which tries other upstreams.
		}
	}
	return done
}

// HandleREST forwards a REST call (e.g. Esplora) with retries.
func (r *Router) HandleREST(ctx context.Context, method, p, rawQuery string, body []byte, contentType string) (int, http.Header, []byte) {
	tried := map[*upstream.Upstream]bool{}
	var lastErr error
	var lastStatus int
	var lastBody []byte
	var lastHdr http.Header
	for range r.Cfg.MaxAttempts {
		u, err := r.pick(ctx, "", upstream.ProtoREST, 1, tried, nil)
		if err != nil {
			// Keep the more useful upstream error if one was already seen.
			if lastErr == nil || errors.Is(err, errRateLimited) {
				lastErr = err
			}
			break
		}
		tried[u] = true
		start := time.Now()
		status, rb, hdr, err := u.DoREST(ctx, method, p, rawQuery, body, contentType)
		o := upstream.ClassifyREST(status, rb, hdr, err, ctx.Err() != nil)
		d := time.Since(start)
		u.Report("", o, d)
		observe(r.Name, u, o, d)
		switch o.Kind {
		case upstream.OK:
			metrics.ClientRequests.WithLabelValues(r.Name, "ok").Inc()
			return status, hdr, rb
		case upstream.Aborted:
			return 499, nil, nil
		case upstream.Unsupported, upstream.CannotServe, upstream.RateLimited, upstream.Failure:
		}
		if status > 0 && rb != nil {
			lastStatus, lastBody, lastHdr = status, rb, hdr
		}
		lastErr = fmt.Errorf("%s: %s", u.Name, o.Msg)
	}
	if lastBody != nil {
		metrics.ClientRequests.WithLabelValues(r.Name, "error").Inc()
		return lastStatus, lastHdr, lastBody
	}
	metrics.ClientRequests.WithLabelValues(r.Name, "no_upstream").Inc()
	status := http.StatusBadGateway
	if errors.Is(lastErr, errRateLimited) {
		status = http.StatusTooManyRequests
	}
	msg := errNoUpstream.Error()
	if lastErr != nil {
		msg = lastErr.Error()
	}
	b, _ := json.Marshal(map[string]string{"error": msg})
	return status, http.Header{"Content-Type": {"application/json"}}, b
}

// runProbes probes every upstream at the health interval until ctx ends.
func (r *Router) runProbes(ctx context.Context) {
	defer close(r.done)
	t := time.NewTicker(r.defaults.HealthInterval)
	defer t.Stop()
	for {
		r.ProbeAll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// ProbeAll probes all upstreams concurrently and waits.
func (r *Router) ProbeAll(ctx context.Context) {
	var wg sync.WaitGroup
	for _, u := range r.Upstreams() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u.Probe(ctx, r.Cfg)
		}()
	}
	wg.Wait()
}

func (r *Router) start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	r.cancel, r.done = cancel, make(chan struct{})
	go r.runProbes(ctx)
}

func (r *Router) stop() {
	if r.cancel != nil {
		r.cancel()
		<-r.done
	}
}
