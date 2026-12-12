package proxy

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lictl/coin-proxy/internal/chain"
	"github.com/lictl/coin-proxy/internal/jsonrpc"
	"github.com/lictl/coin-proxy/internal/metrics"
	"github.com/lictl/coin-proxy/internal/upstream"
)

// BroadcastResult is the answer of POST /{chain}/broadcast.
type BroadcastResult struct {
	TxID         string            `json:"txid,omitempty"`
	Upstream     string            `json:"upstream,omitempty"` // first upstream that accepted it
	Accepted     []string          `json:"accepted_by,omitempty"`
	AlreadyKnown []string          `json:"already_known_by,omitempty"`
	Rejected     map[string]string `json:"rejected_by,omitempty"` // the network refused the tx
	Errors       map[string]string `json:"errors,omitempty"`      // transport, rate limit, …
	Pending      []string          `json:"pending,omitempty"`     // still sending when we answered
	Status       int               `json:"-"`

	winnerBody []byte // JSON-RPC response of the winner, when it was JSON-RPC
	rejectBody []byte // first JSON-RPC rejection, for intercepted calls
}

type sendKind int

const (
	sendAccepted sendKind = iota
	sendKnown
	sendRejected
	sendFailed
)

type sendResult struct {
	u    *upstream.Upstream
	kind sendKind
	txid string
	msg  string
	body []byte // JSON-RPC response body
}

func (r *Router) interceptsBroadcast(method string) bool {
	return r.Cfg.Broadcast.InterceptRPC && method == r.Spec.SendMethod
}

// broadcastTargets picks up to fanout upstreams, best first, that can
// take a submission now: JSON-RPC upstreams offering the send method and,
// for Bitcoin, Esplora REST upstreams (POST /tx).
func (r *Router) broadcastTargets(ctx context.Context) []*upstream.Upstream {
	now := time.Now()
	cands := r.candidates(r.Spec.SendMethod, upstream.ProtoJSONRPC, nil, now)
	if r.Spec.Kind == chain.Bitcoin {
		cands = append(cands, r.candidates("", upstream.ProtoREST, nil, now)...)
	}
	k := r.Cfg.Broadcast.Fanout
	if k <= 0 {
		k = len(cands)
	}
	var out []*upstream.Upstream
	for _, u := range order(cands, "") {
		if len(out) == k {
			break
		}
		if ok, _ := u.TakeToken(now, 1); ok && u.Begin(now) {
			out = append(out, u)
		}
	}
	if len(out) == 0 { // all throttled: queue briefly on the best one
		if u, err := r.pick(ctx, r.Spec.SendMethod, upstream.ProtoJSONRPC, 1, nil, nil, ""); err == nil {
			out = append(out, u)
		} else if r.Spec.Kind == chain.Bitcoin {
			if u, err := r.pick(ctx, "", upstream.ProtoREST, 1, nil, nil, ""); err == nil {
				out = append(out, u)
			}
		}
	}
	return out
}

// Broadcast submits a raw transaction to several upstreams at once and
// returns as soon as one accepts it (or already knows it). The other
// submissions finish in the background. rpcParams, when set, are the
// client's own send-method params, forwarded unchanged to JSON-RPC
// upstreams.
func (r *Router) Broadcast(ctx context.Context, tx, encoding string, rpcParams json.RawMessage) BroadcastResult {
	if r.Spec.SendMethod == "" {
		return BroadcastResult{Status: http.StatusNotImplemented, Errors: map[string]string{"proxy": "broadcast not supported for this chain"}}
	}
	targets := r.broadcastTargets(ctx)
	if len(targets) == 0 {
		metrics.Broadcasts.WithLabelValues(r.Name, "no_upstream").Inc()
		return BroadcastResult{Status: http.StatusServiceUnavailable, Errors: map[string]string{"proxy": errNoUpstream.Error()}}
	}
	if len(rpcParams) == 0 {
		rpcParams = r.Spec.SendParams(tx, encoding)
	}
	rpcBody, _ := json.Marshal(jsonrpc.Request{JSONRPC: "2.0", ID: json.RawMessage("1"), Method: r.Spec.SendMethod, Params: rpcParams})

	// Submissions outlive the client request so the tx still propagates.
	bg, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*r.defaults.UpstreamTimeout)
	results := make(chan sendResult, len(targets))
	for _, u := range targets {
		go func() { results <- r.sendTo(bg, u, tx, rpcBody) }()
	}

	res := BroadcastResult{Rejected: map[string]string{}, Errors: map[string]string{}}
	var mu sync.Mutex
	pending := map[string]bool{}
	for _, u := range targets {
		pending[u.Name] = true
	}
	apply := func(sr sendResult) {
		mu.Lock()
		defer mu.Unlock()
		delete(pending, sr.u.Name)
		switch sr.kind {
		case sendAccepted, sendKnown:
			if sr.kind == sendAccepted {
				res.Accepted = append(res.Accepted, sr.u.Name)
			} else {
				res.AlreadyKnown = append(res.AlreadyKnown, sr.u.Name)
			}
			if res.Upstream == "" {
				res.Upstream, res.TxID = sr.u.Name, sr.txid
				if sr.kind == sendAccepted {
					res.winnerBody = sr.body
				}
			}
		case sendRejected:
			res.Rejected[sr.u.Name] = sr.msg
			if res.rejectBody == nil {
				res.rejectBody = sr.body
			}
		case sendFailed:
			res.Errors[sr.u.Name] = sr.msg
		}
	}

	received := 0
wait:
	for received < len(targets) && res.Upstream == "" {
		select {
		case sr := <-results:
			received++
			apply(sr)
		case <-ctx.Done():
			break wait // client gone: the rest finishes in the background
		}
	}
	mu.Lock()
	for name := range pending {
		res.Pending = append(res.Pending, name)
	}
	mu.Unlock()
	remaining := len(targets) - received
	go func() {
		defer cancel()
		for range remaining {
			sr := <-results
			if sr.kind == sendRejected || sr.kind == sendFailed {
				slog.Debug("background broadcast result", "chain", r.Name, "upstream", sr.u.Name, "error", sr.msg)
			}
		}
	}()

	switch {
	case res.Upstream != "":
		if res.TxID == "" {
			if id, err := r.Spec.TxID(tx, encoding); err == nil {
				res.TxID = id
			}
		}
		res.Status = http.StatusOK
		metrics.Broadcasts.WithLabelValues(r.Name, "ok").Inc()
	case len(res.Rejected) > 0:
		res.Status = http.StatusUnprocessableEntity
		metrics.Broadcasts.WithLabelValues(r.Name, "rejected").Inc()
	default:
		res.Status = http.StatusBadGateway
		metrics.Broadcasts.WithLabelValues(r.Name, "failed").Inc()
	}
	return res
}

func (r *Router) sendTo(ctx context.Context, u *upstream.Upstream, tx string, rpcBody []byte) sendResult {
	start := time.Now()
	if u.Protocol() == upstream.ProtoREST {
		status, rb, hdr, err := u.DoREST(ctx, http.MethodPost, "/tx", "", []byte(strings.TrimSpace(tx)), "text/plain")
		base := upstream.ClassifyREST(status, rb, hdr, err, false)
		// retry_on_status only affects health accounting here: for a
		// broadcast, a 4xx body is the network's verdict on the tx.
		o := u.Adjust(base, rb)
		d := time.Since(start)
		u.Report("", o, d)
		observe(r.Name, u, o, d)
		switch {
		case base.Kind == upstream.OK && status == http.StatusOK:
			return sendResult{u: u, kind: sendAccepted, txid: strings.TrimSpace(string(rb))}
		case status >= 400 && status < 500 && r.Spec.AlreadyKnown.Match(rb):
			return sendResult{u: u, kind: sendKnown}
		case base.Kind == upstream.OK && status >= 400:
			return sendResult{u: u, kind: sendRejected, msg: truncate(string(rb), 300)}
		}
		return sendResult{u: u, kind: sendFailed, msg: o.Msg}
	}

	status, rb, hdr, err := u.PostJSON(ctx, rpcBody)
	o, resp := upstream.ClassifyJSONRPC(r.Spec, status, rb, hdr, err, false)
	o = u.Adjust(o, rb)
	d := time.Since(start)
	u.Report(r.Spec.SendMethod, o, d)
	observe(r.Name, u, o, d)
	switch {
	case resp != nil && resp.Error == nil && o.Kind == upstream.OK:
		var txid string
		_ = json.Unmarshal(resp.Result, &txid)
		return sendResult{u: u, kind: sendAccepted, txid: txid, body: rb}
	case resp != nil && resp.Error != nil && r.Spec.AlreadyKnown.MatchString(resp.Error.Message):
		return sendResult{u: u, kind: sendKnown}
	case resp != nil && resp.Error != nil && o.Kind == upstream.OK:
		return sendResult{u: u, kind: sendRejected, msg: resp.Error.Message, body: rb}
	}
	return sendResult{u: u, kind: sendFailed, msg: o.Msg}
}

// broadcastRPC serves an intercepted send-method call.
func (r *Router) broadcastRPC(ctx context.Context, it jsonrpc.Item) []byte {
	tx, enc, err := r.Spec.RawTxFromParams(it.Req.Params)
	if err != nil {
		return jsonrpc.ErrorResponse(it.Req.ID, -32602, err.Error())
	}
	res := r.Broadcast(ctx, tx, enc, it.Req.Params)
	switch {
	case res.winnerBody != nil:
		return jsonrpc.WithID(res.winnerBody, it.Req.ID)
	case res.Upstream != "" && res.TxID != "":
		txid, _ := json.Marshal(res.TxID)
		return jsonrpc.ResultResponse(it.Req, txid)
	case res.rejectBody != nil:
		return jsonrpc.WithID(res.rejectBody, it.Req.ID)
	}
	return jsonrpc.ErrorResponse(it.Req.ID, jsonrpc.CodeNoUpstream, "broadcast failed: "+summarize(res))
}

// broadcastREST serves an intercepted Esplora POST /tx: the body is the
// raw tx hex, the answer is the txid as text.
func (r *Router) broadcastREST(ctx context.Context, tx string) (int, http.Header, []byte) {
	res := r.Broadcast(ctx, tx, "", nil)
	h := http.Header{"Content-Type": {"text/plain"}}
	if res.Status == http.StatusOK {
		h.Set("X-Upstream", res.Upstream)
		return http.StatusOK, h, []byte(res.TxID)
	}
	status := res.Status
	if status == http.StatusUnprocessableEntity {
		status = http.StatusBadRequest // what Esplora answers for a refused tx
	}
	return status, h, []byte(summarize(res))
}

func summarize(res BroadcastResult) string {
	parts := make([]string, 0, len(res.Rejected)+len(res.Errors))
	for n, m := range res.Rejected {
		parts = append(parts, n+": "+m)
	}
	for n, m := range res.Errors {
		parts = append(parts, n+": "+m)
	}
	if len(parts) == 0 {
		return "no upstream accepted the transaction"
	}
	return strings.Join(parts, "; ")
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
