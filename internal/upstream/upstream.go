// Package upstream tracks the live state of one node endpoint: health
// (circuit breaker), adaptive rate limit, latency, head height and the
// capabilities discovered at runtime.
package upstream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"path"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"github.com/lictl/coin-proxy/internal/chain"
	"github.com/lictl/coin-proxy/internal/config"
)

// Protocols.
const (
	ProtoAuto    = "auto"
	ProtoJSONRPC = "jsonrpc"
	ProtoREST    = "rest"
)

// Tunables for the breaker and adaptive limiter.
const (
	breakerBase   = 2 * time.Second
	breakerMax    = 5 * time.Minute
	rlBackoffBase = time.Second
	rlBackoffMax  = time.Minute
	minLearnedRPS = 0.2
	ewmaAlpha     = 0.2
)

type tri int8

const (
	unknown tri = iota
	yes
	no
)

// Options are chain-wide settings.
type Options struct {
	FailureThreshold int
	UnsupportedTTL   time.Duration
	MaxResponseBytes int64
}

// Upstream is safe for concurrent use.
type Upstream struct {
	Chain string
	Name  string
	Cfg   config.Upstream

	spec    *chain.Spec
	opts    Options
	client  *http.Client
	limiter *rate.Limiter
	log     *slog.Logger

	mu             sync.Mutex
	protocol       string
	probed         bool
	adminDisabled  bool
	identityErr    string
	identityAt     time.Time
	consecFails    int
	open           bool
	openUntil      time.Time
	breakerBackoff time.Duration
	halfOpenBusy   bool
	cooldownUntil  time.Time
	rlBackoff      time.Duration
	lastAdjust     time.Time
	latencyMs      float64
	errRate        float64
	height         uint64
	heightAt       time.Time
	batch          tri
	batchAt        time.Time // when batch support was last learned
	unsupported    map[string]time.Time
	methodsProbeAt time.Time
	lastErr        string
	lastErrAt      time.Time
	window         rateWindow

	// Periodic quota.
	quotaPeriod  config.Period
	quotaExtra   *regexp.Regexp
	quotaStart   time.Time // start of the current window
	quotaUsed    int64     // round trips in the current window
	quotaUntil   time.Time // exhausted until (window end)
	quotaLearned int64     // usage when the quota last ran out

	lastRejection string
	routesOK      map[string]bool // REST routes this upstream has served

	inflight    atomic.Int64
	total       atomic.Uint64
	failures    atomic.Uint64
	rateLimited atomic.Uint64
	rejected    atomic.Uint64
}

// New builds an upstream from config.
func New(chainName string, cfg config.Upstream, spec *chain.Spec, opts Options, client *http.Client) *Upstream {
	u := &Upstream{
		Chain:       chainName,
		Name:        cfg.Name,
		Cfg:         cfg,
		spec:        spec,
		opts:        opts,
		client:      client,
		protocol:    cfg.Protocol,
		unsupported: map[string]time.Time{},
		log:         slog.With("chain", chainName, "upstream", cfg.Name),
	}
	if cfg.RateLimit.RPS > 0 {
		u.limiter = rate.NewLimiter(rate.Limit(cfg.RateLimit.RPS), u.configuredBurst())
	} else {
		u.limiter = rate.NewLimiter(rate.Inf, 1)
	}
	switch cfg.Batch {
	case "true":
		u.batch = yes
	case "false":
		u.batch = no
	}
	// An explicit protocol is usable before the first probe finishes.
	u.probed = cfg.Protocol != ProtoAuto
	u.adminDisabled = cfg.Disabled
	// Validated by config; fall back to daily if called with raw input.
	if p, err := config.ParsePeriod(cfg.Quota.Period); err == nil {
		u.quotaPeriod = p
	} else {
		u.quotaPeriod = config.Period{Every: 24 * time.Hour}
	}
	if len(cfg.Quota.ErrorPatterns) > 0 {
		if re, err := regexp.Compile("(?i)" + strings.Join(cfg.Quota.ErrorPatterns, "|")); err == nil {
			u.quotaExtra = re
		}
	}
	u.quotaStart, _ = u.quotaPeriod.Window(time.Now())
	return u
}

func (u *Upstream) configuredBurst() int {
	if u.Cfg.RateLimit.Burst > 0 {
		return u.Cfg.RateLimit.Burst
	}
	return max(1, int(math.Ceil(u.Cfg.RateLimit.RPS)))
}

// SameConfig reports whether cfg would build an identical upstream.
func (u *Upstream) SameConfig(cfg config.Upstream) bool { return reflect.DeepEqual(u.Cfg, cfg) }

// Protocol returns the configured or detected protocol.
func (u *Upstream) Protocol() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.protocol
}

// Height returns the last observed head height and when it was seen.
func (u *Upstream) Height() (uint64, time.Time) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.height, u.heightAt
}

// Score is used for weighted selection: higher is better.
func (u *Upstream) Score() float64 {
	u.mu.Lock()
	defer u.mu.Unlock()
	lat := u.latencyMs
	if lat == 0 {
		lat = 200 // unknown: assume mediocre
	}
	health := (1 - u.errRate) * (1 - u.errRate)
	return u.Cfg.Weight * health * 1000 / (lat + 20 + 10*float64(u.inflight.Load()))
}

// Usable reports whether the upstream may receive method over proto now.
// It has no side effects.
//
// For REST, method is a route key from RouteKey (or "" for any route);
// allow/deny lists apply to JSON-RPC methods only.
func (u *Upstream) Usable(method, proto string, now time.Time) bool {
	if proto == ProtoJSONRPC && !u.Cfg.Methods.Allowed(method) {
		return false
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.adminDisabled || u.identityErr != "" || !u.probed || u.protocol != proto {
		return false
	}
	if now.Before(u.cooldownUntil) || u.quotaExhaustedLocked(now) {
		return false
	}
	if u.open && (now.Before(u.openUntil) || u.halfOpenBusy) {
		return false
	}
	if until, ok := u.unsupported[method]; ok {
		if now.Before(until) {
			return false
		}
		delete(u.unsupported, method)
	}
	return true
}

// rollQuotaLocked starts a new quota window when the current one ended.
func (u *Upstream) rollQuotaLocked(now time.Time) {
	start, _ := u.quotaPeriod.Window(now)
	if !start.Equal(u.quotaStart) {
		u.quotaStart, u.quotaUsed = start, 0
	}
}

// quotaExhaustedLocked reports whether the quota is used up for now.
func (u *Upstream) quotaExhaustedLocked(now time.Time) bool {
	u.rollQuotaLocked(now)
	if now.Before(u.quotaUntil) {
		return true
	}
	return u.Cfg.Quota.Calls > 0 && u.quotaUsed >= u.Cfg.Quota.Calls
}

// AddQuotaUsage records extra billable calls (e.g. batch items beyond the
// first, which most providers bill individually).
func (u *Upstream) AddQuotaUsage(n int64) {
	if n <= 0 {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.rollQuotaLocked(time.Now())
	u.quotaUsed += n
}

// Adjust applies this upstream's own rules to a classified outcome:
// retry_on_status policy answers and extra quota error patterns.
func (u *Upstream) Adjust(o Outcome, body []byte) Outcome {
	switch o.Kind {
	case Aborted, QuotaExceeded:
		return o
	case OK, Unsupported, CannotServe, RateLimited, Failure:
	}
	if u.quotaExtra != nil && (o.Kind != OK || o.Status >= 400 || o.Msg != "") && u.quotaExtra.Match(body) {
		return Outcome{Kind: QuotaExceeded, Status: o.Status, Msg: "quota error pattern: " + o.Msg}
	}
	if o.Status != 0 && o.Kind != RateLimited && slices.Contains(u.Cfg.RetryOnStatus, o.Status) {
		return Outcome{Kind: CannotServe, Status: o.Status, Policy: true, Msg: fmt.Sprintf("policy answer: http %d", o.Status)}
	}
	return o
}

// RouteKey is the key under which a REST route's support is tracked.
func RouteKey(template string) string { return "rest " + template }

// RouteServed records that this upstream answered the route successfully,
// so a later 404 on it means "no such resource", not "no such route".
func (u *Upstream) RouteServed(template string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.routesOK == nil {
		u.routesOK = map[string]bool{}
	}
	if !u.routesOK[template] && len(u.routesOK) < 1000 {
		u.routesOK[template] = true
	}
}

// KnowsRoute reports whether RouteServed was recorded for the route.
func (u *Upstream) KnowsRoute(template string) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.routesOK[template]
}

// SupportsBatch reports whether batches can be sent as a single request.
func (u *Upstream) SupportsBatch() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.batch == yes
}

// SetBatchSupport records a runtime discovery.
func (u *Upstream) SetBatchSupport(ok bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.Cfg.Batch != "auto" {
		return
	}
	if ok {
		u.batch = yes
	} else {
		u.batch = no
	}
	u.batchAt = time.Now()
}

// Begin starts an attempt. With an open circuit whose cooldown elapsed, only
// one trial request is let through (half-open).
func (u *Upstream) Begin(now time.Time) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.open {
		if now.Before(u.openUntil) || u.halfOpenBusy {
			return false
		}
		u.halfOpenBusy = true
	}
	u.window.add(now)
	u.inflight.Add(1)
	return true
}

// TakeToken consumes cost tokens if available now, otherwise returns the wait.
func (u *Upstream) TakeToken(now time.Time, cost int) (bool, time.Duration) {
	if u.limiter.Limit() == rate.Inf {
		return true, 0
	}
	cost = min(cost, u.limiter.Burst())
	r := u.limiter.ReserveN(now, cost)
	if !r.OK() {
		return false, time.Hour
	}
	d := r.DelayFrom(now)
	if d > 0 {
		r.CancelAt(now)
		return false, d
	}
	return true, 0
}

// WaitToken blocks until cost tokens are available or ctx ends.
func (u *Upstream) WaitToken(ctx context.Context, cost int) error {
	if u.limiter.Limit() == rate.Inf {
		return nil
	}
	return u.limiter.WaitN(ctx, min(cost, u.limiter.Burst()))
}

// Cancel undoes Begin without recording an outcome.
func (u *Upstream) Cancel() {
	u.inflight.Add(-1)
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.open {
		u.halfOpenBusy = false
	}
}

// Report ends an attempt started with Begin.
func (u *Upstream) Report(method string, o Outcome, latency time.Duration) {
	u.inflight.Add(-1)
	u.record(method, o, latency, time.Now())
}

func (u *Upstream) record(method string, o Outcome, latency time.Duration, now time.Time) {
	counted := o.Kind != Aborted && !o.Learned
	if counted {
		u.total.Add(1)
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if counted {
		u.rollQuotaLocked(now)
		u.quotaUsed++
	}
	if o.Policy {
		u.rejected.Add(1)
		u.lastRejection = o.Msg
	}
	switch o.Kind {
	case Aborted:
		if u.open {
			u.halfOpenBusy = false
		}
	case OK, Unsupported, CannotServe:
		u.consecFails = 0
		if u.open {
			u.open, u.halfOpenBusy, u.breakerBackoff = false, false, 0
			u.log.Info("upstream recovered")
		}
		u.observeLatency(latency)
		u.errRate *= 1 - ewmaAlpha
		u.rlBackoff = 0
		if o.Kind == Unsupported && method != "" {
			if _, had := u.unsupported[method]; !had {
				u.log.Info("method unsupported by upstream", "method", method, "reason", o.Msg)
			}
			u.unsupported[method] = now.Add(u.opts.UnsupportedTTL)
		}
		u.aimdIncrease(now)
	case RateLimited:
		u.rateLimited.Add(1)
		if u.rlBackoff == 0 {
			u.rlBackoff = rlBackoffBase
		} else {
			u.rlBackoff = min(2*u.rlBackoff, rlBackoffMax)
		}
		d := max(o.RetryAfter, u.rlBackoff)
		u.cooldownUntil = now.Add(d)
		// Answering 429 means it is alive: close the breaker, rely on cooldown.
		u.open, u.halfOpenBusy = false, false
		u.consecFails = 0
		u.aimdDecrease(now)
		u.setErr(o.Msg, now)
		u.log.Warn("upstream rate limited", "cooldown", d, "rps", u.limitString())
	case QuotaExceeded:
		_, end := u.quotaPeriod.Window(now)
		u.quotaUntil = end
		u.quotaLearned = u.quotaUsed
		// It answered: not a health failure.
		u.open, u.halfOpenBusy, u.consecFails = false, false, 0
		u.setErr(o.Msg, now)
		u.log.Warn("upstream quota exhausted", "until", end, "calls_this_window", u.quotaUsed)
	case Failure:
		u.failures.Add(1)
		u.errRate = u.errRate*(1-ewmaAlpha) + ewmaAlpha
		u.consecFails++
		u.setErr(o.Msg, now)
		if u.open || u.consecFails >= u.opts.FailureThreshold {
			u.trip(now)
		}
	}
}

func (u *Upstream) observeLatency(d time.Duration) {
	ms := float64(d) / float64(time.Millisecond)
	if ms <= 0 {
		return
	}
	if u.latencyMs == 0 {
		u.latencyMs = ms
	} else {
		u.latencyMs = u.latencyMs*(1-ewmaAlpha) + ms*ewmaAlpha
	}
}

func (u *Upstream) setErr(msg string, now time.Time) {
	u.lastErr, u.lastErrAt = msg, now
}

func (u *Upstream) trip(now time.Time) {
	if u.breakerBackoff == 0 {
		u.breakerBackoff = breakerBase
	} else {
		u.breakerBackoff = min(2*u.breakerBackoff, breakerMax)
	}
	u.open, u.halfOpenBusy = true, false
	u.openUntil = now.Add(u.breakerBackoff)
	u.log.Warn("upstream circuit opened", "retry_in", u.breakerBackoff, "last_error", u.lastErr)
}

// aimdDecrease halves the allowed rate after a 429. Without a configured
// limit, it learns one from the rate observed when the 429 arrived.
func (u *Upstream) aimdDecrease(now time.Time) {
	cur := u.limiter.Limit()
	var next float64
	if cur == rate.Inf {
		next = max(minLearnedRPS, u.window.rate(now)*0.7)
	} else {
		next = max(minLearnedRPS, float64(cur)*0.5)
	}
	u.limiter.SetLimitAt(now, rate.Limit(next))
	u.limiter.SetBurstAt(now, max(1, int(next)))
	u.lastAdjust = now
}

// aimdIncrease slowly raises the rate back after success.
func (u *Upstream) aimdIncrease(now time.Time) {
	cur := u.limiter.Limit()
	if cur == rate.Inf || now.Sub(u.lastAdjust) < time.Second {
		return
	}
	base := u.Cfg.RateLimit.RPS
	if base > 0 && float64(cur) >= base {
		return
	}
	u.lastAdjust = now
	var next float64
	if base > 0 {
		next = float64(cur) + base*0.05
		if next >= base {
			u.limiter.SetLimitAt(now, rate.Limit(base))
			u.limiter.SetBurstAt(now, u.configuredBurst())
			return
		}
	} else {
		next = float64(cur) + max(0.5, float64(cur)*0.05)
	}
	u.limiter.SetLimitAt(now, rate.Limit(next))
	u.limiter.SetBurstAt(now, max(1, int(next)))
}

func (u *Upstream) limitString() string {
	l := u.limiter.Limit()
	if l == rate.Inf {
		return "unlimited"
	}
	return fmt.Sprintf("%.2f", float64(l))
}

// Note records an outcome learned outside an attempt (e.g. one item of a
// batch answer).
func (u *Upstream) Note(method string, o Outcome) {
	o.Learned = true
	u.record(method, o, 0, time.Now())
}

// MarkUnsupported records that method is not offered by this upstream.
func (u *Upstream) MarkUnsupported(method, reason string) {
	u.record(method, Outcome{Kind: Unsupported, Msg: reason, Learned: true}, 0, time.Now())
}

// SetAdminDisabled toggles the operator switch.
func (u *Upstream) SetAdminDisabled(v bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.adminDisabled = v
}

// Reset clears breaker, cooldown, learned limits and unsupported methods.
func (u *Upstream) Reset() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.open, u.halfOpenBusy, u.breakerBackoff, u.consecFails = false, false, 0, 0
	u.cooldownUntil, u.rlBackoff = time.Time{}, 0
	u.quotaUntil = time.Time{}
	u.unsupported = map[string]time.Time{}
	u.routesOK = nil
	u.errRate = 0
	now := time.Now()
	if u.Cfg.RateLimit.RPS > 0 {
		u.limiter.SetLimitAt(now, rate.Limit(u.Cfg.RateLimit.RPS))
		u.limiter.SetBurstAt(now, u.configuredBurst())
	} else {
		u.limiter.SetLimitAt(now, rate.Inf)
	}
}

// ---- HTTP ----

var errTooLarge = errors.New("upstream response too large")

// PostJSON sends a JSON-RPC body.
func (u *Upstream) PostJSON(ctx context.Context, body []byte) (int, []byte, http.Header, error) {
	return u.do(ctx, http.MethodPost, u.Cfg.URL, body, "application/json")
}

// DoREST forwards a REST call below the upstream base URL.
func (u *Upstream) DoREST(ctx context.Context, method, p, rawQuery string, body []byte, contentType string) (int, []byte, http.Header, error) {
	full := strings.TrimRight(u.Cfg.URL, "/") + path.Clean("/"+p)
	if rawQuery != "" {
		full += "?" + rawQuery
	}
	return u.do(ctx, method, full, body, contentType)
}

func (u *Upstream) do(ctx context.Context, method, url string, body []byte, contentType string) (int, []byte, http.Header, error) {
	ctx, cancel := context.WithTimeout(ctx, u.Cfg.Timeout)
	defer cancel()
	var rd io.Reader
	if len(body) > 0 {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return 0, nil, nil, err
	}
	if contentType != "" && len(body) > 0 {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("User-Agent", "coin-proxy")
	for k, v := range u.Cfg.Headers {
		req.Header.Set(k, v)
	}
	resp, err := u.client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, u.opts.MaxResponseBytes+1))
	if err != nil {
		return resp.StatusCode, nil, resp.Header, err
	}
	if int64(len(b)) > u.opts.MaxResponseBytes {
		return resp.StatusCode, nil, resp.Header, errTooLarge
	}
	return resp.StatusCode, b, resp.Header, nil
}

// ---- status ----

// Status is a JSON-friendly snapshot.
type Status struct {
	Name          string    `json:"name"`
	URL           string    `json:"url"`
	Protocol      string    `json:"protocol"`
	Priority      int       `json:"priority"`
	Weight        float64   `json:"weight"`
	State         string    `json:"state"`
	Height        uint64    `json:"height"`
	LatencyMs     float64   `json:"latency_ms"`
	ErrorRate     float64   `json:"error_rate"`
	RateLimit     string    `json:"rate_limit_rps"`
	Batch         string    `json:"batch"`
	Inflight      int64     `json:"inflight"`
	Total         uint64    `json:"requests_total"`
	Failures      uint64    `json:"failures_total"`
	RateLimited   uint64    `json:"rate_limited_total"`
	Unsupported   []string  `json:"unsupported_methods,omitempty"`
	LastError     string    `json:"last_error,omitempty"`
	LastErrorAt   time.Time `json:"last_error_at,omitzero"`
	CooldownUntil time.Time `json:"cooldown_until,omitzero"`
	OpenUntil     time.Time `json:"circuit_open_until,omitzero"`
	Quota         Quota     `json:"quota"`
	Rejections    uint64    `json:"policy_rejections_total"`
	LastRejection string    `json:"last_policy_rejection,omitempty"`
}

// Quota is the quota part of Status.
type Quota struct {
	Period    string    `json:"period"`
	Used      int64     `json:"used"`
	Limit     int64     `json:"limit,omitempty"`
	Remaining *int64    `json:"remaining,omitempty"`
	Learned   int64     `json:"learned_limit,omitempty"` // usage when it last ran out
	ResetAt   time.Time `json:"reset_at"`
	Exhausted bool      `json:"exhausted"`
}

// State is a short label for metrics and status.
func (u *Upstream) State(now time.Time) string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.stateLocked(now)
}

func (u *Upstream) stateLocked(now time.Time) string {
	switch {
	case u.adminDisabled:
		return "disabled"
	case u.identityErr != "":
		return "wrong_chain"
	case !u.probed && u.lastErr != "":
		return "down"
	case !u.probed:
		return "probing"
	case u.open && now.Before(u.openUntil):
		return "circuit_open"
	case u.open:
		return "half_open"
	case u.quotaExhaustedLocked(now):
		return "quota_exhausted"
	case now.Before(u.cooldownUntil):
		return "rate_limited"
	}
	return "healthy"
}

// Snapshot returns the current status.
func (u *Upstream) Snapshot(now time.Time) Status {
	u.mu.Lock()
	defer u.mu.Unlock()
	s := Status{
		Name: u.Name, URL: config.RedactURL(u.Cfg.URL), Protocol: u.protocol,
		Priority: u.Cfg.Priority, Weight: u.Cfg.Weight,
		State: u.stateLocked(now), Height: u.height,
		LatencyMs: math.Round(u.latencyMs*10) / 10, ErrorRate: math.Round(u.errRate*1000) / 1000,
		RateLimit: u.limitString(), Batch: [...]string{"unknown", "yes", "no"}[u.batch],
		Inflight: u.inflight.Load(), Total: u.total.Load(), Failures: u.failures.Load(), RateLimited: u.rateLimited.Load(),
		LastError: u.lastErr, LastErrorAt: u.lastErrAt,
	}
	if u.identityErr != "" {
		s.LastError = u.identityErr
	}
	if now.Before(u.cooldownUntil) {
		s.CooldownUntil = u.cooldownUntil
	}
	if u.open {
		s.OpenUntil = u.openUntil
	}
	s.Quota = u.quotaLocked(now)
	s.Rejections, s.LastRejection = u.rejected.Load(), u.lastRejection
	for m, until := range u.unsupported {
		if now.Before(until) {
			s.Unsupported = append(s.Unsupported, m)
		}
	}
	return s
}

func (u *Upstream) quotaLocked(now time.Time) Quota {
	exhausted := u.quotaExhaustedLocked(now)
	_, end := u.quotaPeriod.Window(now)
	q := Quota{Period: u.Cfg.Quota.Period, Used: u.quotaUsed, Limit: u.Cfg.Quota.Calls,
		Learned: u.quotaLearned, ResetAt: end, Exhausted: exhausted}
	if q.Limit > 0 {
		r := max(0, q.Limit-q.Used)
		if exhausted {
			r = 0
		}
		q.Remaining = &r
	}
	return q
}

// QuotaSnapshot returns the quota state.
func (u *Upstream) QuotaSnapshot(now time.Time) Quota {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.quotaLocked(now)
}

// EffectiveRPS returns the current limiter rate, or -1 when unlimited.
func (u *Upstream) EffectiveRPS() float64 {
	l := u.limiter.Limit()
	if l == rate.Inf {
		return -1
	}
	return float64(l)
}

// rateWindow counts requests in 1s buckets over the last 10s.
type rateWindow struct {
	buckets [10]uint32
	secs    [10]int64
}

func (w *rateWindow) add(now time.Time) {
	s := now.Unix()
	i := s % 10
	if w.secs[i] != s {
		w.secs[i], w.buckets[i] = s, 0
	}
	w.buckets[i]++
}

func (w *rateWindow) rate(now time.Time) float64 {
	s := now.Unix()
	var n uint32
	for i := range w.buckets {
		if s-w.secs[i] < 10 {
			n += w.buckets[i]
		}
	}
	return float64(n) / 10
}
