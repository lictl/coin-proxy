package upstream

import (
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/lictl/coin-proxy/internal/chain"
	"github.com/lictl/coin-proxy/internal/jsonrpc"
)

// Kind is the outcome of one upstream round trip.
type Kind int

// Outcome kinds.
const (
	// OK: a valid answer (including ordinary JSON-RPC errors such as
	// "execution reverted" or "invalid params"). Returned to the client.
	OK Kind = iota
	// Unsupported: the upstream does not offer this method.
	Unsupported
	// CannotServe: healthy node, but it lacks the data (pruned, no txindex…).
	CannotServe
	// RateLimited: 429 or a short-term rate error.
	RateLimited
	// QuotaExceeded: a periodic (daily/monthly) allowance is used up; the
	// upstream is skipped until its quota window resets.
	QuotaExceeded
	// Failure: transport error, 5xx, garbage, auth failure.
	Failure
	// Aborted: the client went away; not the upstream's fault.
	Aborted
)

func (k Kind) String() string {
	return [...]string{"ok", "unsupported", "cannot_serve", "rate_limited", "quota_exceeded", "failure", "aborted"}[k]
}

// Outcome describes a round trip.
type Outcome struct {
	Kind       Kind
	Status     int
	RetryAfter time.Duration
	Msg        string
	// Policy marks a CannotServe produced by retry_on_status.
	Policy bool
	// Learned marks an outcome noted outside a round trip (one item of a
	// batch answer, a route found missing): not counted as a request.
	Learned bool
}

var (
	unsupportedRe = regexp.MustCompile(`(?i)\bmethod\b.{0,80}\b(not (found|supported|available|allowed|enabled|whitelisted)|does not exist|is not available|unsupported|disabled|blocked|forbidden)|unsupported method|not whitelisted|api ?key .{0,40}not (have|allowed)`)
	rateLimitRe   = regexp.MustCompile(`(?i)rate.?limit|too many requests|request limit|limit (reached|exceeded)|exceeded .{0,40}(limit|capacity)|throttl|capacity exceeded`)
	// quotaRe recognises periodic-allowance exhaustion. It is checked
	// before rateLimitRe, so "daily request limit reached" is a quota.
	quotaRe = regexp.MustCompile(`(?i)\b(daily|monthly|per.?day|per.?month)\b.{0,40}\b(limit|quota|requests?|credits?|allowance|count)\b|\b(limit|quota|allowance)\b.{0,40}\b(daily|monthly|per.?day|per.?month|for (the|this) (day|month))\b|quota (exceeded|exhausted|reached|limit)|exceeded .{0,40}quota|out of quota|credits? (exhausted|depleted|exceeded)|out of credits|insufficient credits`)
)

// ClassifyRPCError maps a JSON-RPC error to an outcome kind.
func ClassifyRPCError(spec *chain.Spec, e *jsonrpc.Error) Kind {
	if e == nil {
		return OK
	}
	msg := e.Message
	if len(e.Data) > 0 && len(e.Data) < 512 {
		msg += " " + string(e.Data)
	}
	lower := strings.ToLower(msg)
	// Contract reverts can carry arbitrary text; never treat them as
	// upstream capability errors.
	if e.Code == 3 || strings.Contains(lower, "revert") {
		return OK
	}
	switch {
	case e.Code == -32601:
		return Unsupported
	case quotaRe.MatchString(msg):
		return QuotaExceeded
	case e.Code == -32005 || e.Code == 429 || rateLimitRe.MatchString(msg):
		return RateLimited
	case unsupportedRe.MatchString(msg):
		return Unsupported
	case spec != nil && (spec.CannotServeCode[e.Code] || (spec.CannotServe != nil && spec.CannotServe.MatchString(msg))):
		return CannotServe
	}
	return OK
}

// ClassifyHTTP handles the transport-level part shared by JSON-RPC and REST.
// done is true when the outcome is final.
func ClassifyHTTP(status int, hdr http.Header, err error, aborted bool) (Outcome, bool) {
	if err != nil {
		if aborted {
			return Outcome{Kind: Aborted, Msg: err.Error()}, true
		}
		return Outcome{Kind: Failure, Msg: err.Error()}, true
	}
	if status == http.StatusTooManyRequests {
		return Outcome{Kind: RateLimited, Status: status, RetryAfter: retryAfter(hdr), Msg: "http 429"}, true
	}
	return Outcome{Status: status}, false
}

// ClassifyJSONRPC classifies a single (non-batch) JSON-RPC round trip.
func ClassifyJSONRPC(spec *chain.Spec, status int, body []byte, hdr http.Header, err error, aborted bool) (Outcome, *jsonrpc.Response) {
	if o, done := ClassifyHTTP(status, hdr, err, aborted); done {
		if o.Kind == RateLimited && quotaRe.Match(body) {
			o.Kind, o.Msg = QuotaExceeded, httpMsg(status, body)
		}
		return o, nil
	}
	resp, ok := jsonrpc.ParseResponse(body)
	if !ok {
		return Outcome{Kind: Failure, Status: status, Msg: httpMsg(status, body)}, nil
	}
	k := ClassifyRPCError(spec, resp.Error)
	o := Outcome{Kind: k, Status: status}
	if resp.Error != nil {
		o.Msg = fmt.Sprintf("rpc error %d: %s", resp.Error.Code, truncate(resp.Error.Message, 200))
	}
	if k == OK && status >= 500 {
		o.Kind = Failure
	}
	if k == RateLimited {
		o.RetryAfter = retryAfter(hdr)
	}
	return o, resp
}

// ClassifyREST classifies a REST round trip. Any non-5xx answer is passed
// back to the client as-is.
func ClassifyREST(status int, body []byte, hdr http.Header, err error, aborted bool) Outcome {
	if o, done := ClassifyHTTP(status, hdr, err, aborted); done {
		if o.Kind == RateLimited && quotaRe.Match(body) {
			o.Kind, o.Msg = QuotaExceeded, httpMsg(status, body)
		}
		return o
	}
	if status >= 500 {
		return Outcome{Kind: Failure, Status: status, Msg: httpMsg(status, body)}
	}
	if status == 401 || status == 402 || status == 403 {
		switch {
		case quotaRe.Match(body):
			return Outcome{Kind: QuotaExceeded, Status: status, Msg: httpMsg(status, body)}
		case rateLimitRe.Match(body):
			return Outcome{Kind: RateLimited, Status: status, Msg: httpMsg(status, body)}
		}
	}
	return Outcome{Kind: OK, Status: status}
}

func retryAfter(h http.Header) time.Duration {
	v := h.Get("Retry-After")
	if v == "" {
		return 0
	}
	if s, err := strconv.Atoi(v); err == nil && s >= 0 {
		return min(time.Duration(s)*time.Second, 5*time.Minute)
	}
	if t, err := http.ParseTime(v); err == nil {
		return min(max(time.Until(t), 0), 5*time.Minute)
	}
	return 0
}

func httpMsg(status int, body []byte) string {
	return fmt.Sprintf("http %d: %s", status, truncate(strings.TrimSpace(string(body)), 160))
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
