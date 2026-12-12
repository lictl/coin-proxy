package upstream

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/lictl/coin-proxy/internal/config"
	"github.com/lictl/coin-proxy/internal/jsonrpc"
)

const identityRecheck = 10 * time.Minute

// Probe runs a health check and capability discovery. A successful probe
// closes an open circuit, which is how a dead upstream heals without
// client traffic.
func (u *Upstream) Probe(ctx context.Context, c config.Chain) {
	now := time.Now()
	u.mu.Lock()
	// Probes cost quota too: don't spend it on an exhausted upstream.
	skip := u.adminDisabled || now.Before(u.cooldownUntil) || u.quotaExhaustedLocked(now)
	proto := u.protocol
	u.mu.Unlock()
	if skip {
		return
	}

	switch proto {
	case ProtoJSONRPC:
		u.probeJSONRPC(ctx, c)
	case ProtoREST:
		u.probeREST(ctx, false)
	default: // auto-detect
		ok, why := u.detectJSONRPC(ctx)
		switch {
		case ok:
			u.setProtocol(ProtoJSONRPC)
			u.probeJSONRPC(ctx, c)
		case u.restHealthPath() != "" && u.probeREST(ctx, true):
			u.setProtocol(ProtoREST)
		default:
			u.mu.Lock()
			u.setErr("protocol detection failed: "+why, now)
			u.mu.Unlock()
			u.log.Debug("protocol detection failed", "reason", why)
		}
	}
}

func (u *Upstream) setProtocol(p string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.protocol != p {
		u.log.Info("detected protocol", "protocol", p)
	}
	u.protocol, u.probed = p, true
}

func (u *Upstream) markProbed() {
	u.mu.Lock()
	u.probed = true
	u.mu.Unlock()
}

// call is a probe round trip; the outcome is recorded unless detectOnly.
func (u *Upstream) call(ctx context.Context, method, params string, record bool) (Outcome, *jsonrpc.Response) {
	start := time.Now()
	status, body, hdr, err := u.PostJSON(ctx, jsonrpc.NewRequest(method, json.RawMessage(params)))
	o, resp := ClassifyJSONRPC(u.spec, status, body, hdr, err, ctx.Err() != nil)
	o = u.Adjust(o, body)
	if record {
		u.inflight.Add(1)
		u.Report("", o, time.Since(start))
	}
	return o, resp
}

// detectJSONRPC answers "does this look like a JSON-RPC endpoint of the
// right family" without recording an outcome.
func (u *Upstream) detectJSONRPC(ctx context.Context) (bool, string) {
	o, resp := u.call(ctx, u.spec.HeightMethod, u.spec.HeightParams, false)
	if o.Kind == OK && resp != nil && resp.Error == nil {
		return true, ""
	}
	if o.Msg == "" {
		o.Msg = o.Kind.String()
	}
	return false, o.Msg
}

// probeJSONRPC checks height, identity, batch support and optional methods.
func (u *Upstream) probeJSONRPC(ctx context.Context, c config.Chain) {
	o, resp := u.call(ctx, u.spec.HeightMethod, u.spec.HeightParams, true)
	u.markProbed()
	if o.Kind != OK || resp == nil || resp.Error != nil {
		return
	}
	if h, err := u.spec.ParseHeight(resp.Result); err == nil {
		u.setHeight(h)
	}

	now := time.Now()
	u.mu.Lock()
	needIdentity := u.identityAt.IsZero() || now.Sub(u.identityAt) > identityRecheck
	// "No batch support" is re-checked like unsupported methods: it may
	// have been learned from a transient error.
	needBatch := u.batch == unknown ||
		(u.batch == no && u.Cfg.Batch == "auto" && now.Sub(u.batchAt) > u.opts.UnsupportedTTL)
	needMethods := u.Cfg.ProbeMethods == nil || *u.Cfg.ProbeMethods
	needMethods = needMethods && len(u.spec.ProbeMethods) > 0 &&
		(u.methodsProbeAt.IsZero() || now.Sub(u.methodsProbeAt) > u.opts.UnsupportedTTL)
	u.mu.Unlock()

	if needIdentity && u.spec.CheckIdentity != nil {
		u.checkIdentity(ctx, c)
	}
	if needBatch {
		u.detectBatch(ctx)
	}
	if needMethods {
		u.probeMethods(ctx)
	}
}

func (u *Upstream) checkIdentity(ctx context.Context, c config.Chain) {
	o, resp := u.call(ctx, u.spec.IdentityMethod, "[]", false)
	if o.Kind == Aborted || o.Kind == Failure || o.Kind == RateLimited {
		return // try again next round
	}
	var msg string
	switch {
	case resp == nil:
		msg = "identity check: no response"
	case resp.Error != nil && o.Kind == Unsupported:
		msg = "" // can't verify; don't block
	case resp.Error != nil:
		msg = ""
	default:
		if err := u.spec.CheckIdentity(resp.Result, c); err != nil {
			msg = "wrong chain: " + err.Error()
		}
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if msg != u.identityErr {
		if msg != "" {
			u.log.Error("upstream excluded", "reason", msg)
		} else {
			u.log.Info("upstream identity verified")
		}
	}
	u.identityErr, u.identityAt = msg, time.Now()
}

func (u *Upstream) detectBatch(ctx context.Context) {
	req := func(id int) json.RawMessage {
		params := u.spec.HeightParams
		if params == "" {
			params = "[]"
		}
		return json.RawMessage(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":%s}`, id, u.spec.HeightMethod, params))
	}
	body, _ := json.Marshal([]json.RawMessage{req(1), req(2)})
	status, resp, _, err := u.PostJSON(ctx, body)
	if err != nil || status == http.StatusTooManyRequests || status >= 500 {
		return // inconclusive
	}
	if single, ok := jsonrpc.ParseResponse(resp); ok && single.Error != nil {
		switch ClassifyRPCError(u.spec, single.Error) {
		case RateLimited, QuotaExceeded:
			return // says nothing about batch support
		case OK, Unsupported, CannotServe, Failure, Aborted:
		}
	}
	items, ok := jsonrpc.ParseBatchResponse(resp)
	supported := ok && len(items) == 2
	if supported {
		for _, it := range items {
			if r, ok := jsonrpc.ParseResponse(it); !ok || r.Error != nil {
				supported = false
			}
		}
	}
	u.SetBatchSupport(supported)
	u.log.Debug("batch support detected", "supported", supported)
}

func (u *Upstream) probeMethods(ctx context.Context) {
	now := time.Now()
	for _, pm := range u.spec.ProbeMethods {
		if !u.Cfg.Methods.Allowed(pm.Method) {
			continue
		}
		o, _ := u.call(ctx, pm.Method, pm.Params, false)
		switch o.Kind {
		case Unsupported:
			u.mu.Lock()
			u.unsupported[pm.Method] = now.Add(u.opts.UnsupportedTTL)
			u.mu.Unlock()
		case OK, CannotServe:
			// The method exists (again): forget an earlier "unsupported".
			u.mu.Lock()
			delete(u.unsupported, pm.Method)
			u.mu.Unlock()
		case RateLimited, QuotaExceeded, Failure, Aborted:
			return // inconclusive; retry next cycle
		}
	}
	u.mu.Lock()
	u.methodsProbeAt = now
	u.mu.Unlock()
}

func (u *Upstream) restHealthPath() string {
	if u.Cfg.HealthPath != "" {
		return u.Cfg.HealthPath
	}
	return u.spec.RESTHealthPath
}

func (u *Upstream) probeREST(ctx context.Context, detectOnly bool) bool {
	p := u.restHealthPath()
	if p == "" {
		// Nothing to probe: rely on passive health from real traffic.
		u.markProbed()
		return true
	}
	start := time.Now()
	status, body, hdr, err := u.DoREST(ctx, http.MethodGet, p, "", nil, "")
	o := u.Adjust(ClassifyREST(status, body, hdr, err, ctx.Err() != nil), body)
	if o.Kind == OK && status != http.StatusOK {
		o = Outcome{Kind: Failure, Status: status, Msg: httpMsg(status, body)}
	}
	if detectOnly && o.Kind != OK {
		return false
	}
	u.inflight.Add(1)
	u.Report("", o, time.Since(start))
	u.markProbed()
	if o.Kind != OK {
		return false
	}
	if u.spec.ParseRESTHeight != nil && u.Cfg.HealthPath == "" {
		if h, err := u.spec.ParseRESTHeight(body); err == nil {
			u.setHeight(h)
		}
	}
	return true
}

func (u *Upstream) setHeight(h uint64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.height, u.heightAt = h, time.Now()
}

// ObserveHeight lets passive traffic (e.g. a client's eth_blockNumber)
// update the head height.
func (u *Upstream) ObserveHeight(method string, result json.RawMessage) {
	if method != u.spec.HeightMethod || u.spec.ParseHeight == nil {
		return
	}
	if h, err := u.spec.ParseHeight(result); err == nil {
		u.mu.Lock()
		if h > u.height {
			u.height, u.heightAt = h, time.Now()
		}
		u.mu.Unlock()
	}
}
