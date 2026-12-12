package proxy

import (
	"bytes"
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/lictl/coin-proxy/internal/cache"
	"github.com/lictl/coin-proxy/internal/chain"
	"github.com/lictl/coin-proxy/internal/jsonrpc"
	"github.com/lictl/coin-proxy/internal/metrics"
)

// Cache rules. An answer is cached only when it cannot change:
//   - content addressed by a hash (block by hash, raw block, raw tx in a
//     known block), or
//   - data at least safe_depth blocks below the head (reorg-safe), or
//   - finalized Solana data.
// Answers that carry a moving field (confirmations, nextblockhash, an
// unconfirmed status) are never cached forever. A few practically-stable
// answers get a TTL instead: raw tx hex of unknown confirmation state
// (tx_hex_ttl), older Esplora address-history pages (history_ttl) and,
// only if configured, mutable address views (address_ttl).

// decision: ok=false means "do not cache"; ttl 0 means "until evicted".
type decision struct {
	ok  bool
	ttl time.Duration
}

var (
	forever = decision{ok: true}
	never   = decision{}
)

var rpcCacheable = map[chain.Kind]map[string]bool{
	chain.Bitcoin: {"getblock": true, "getblockheader": true, "getrawtransaction": true, "getblockhash": true},
	chain.EVM: {"eth_chainId": true, "eth_getBlockByHash": true, "eth_getBlockByNumber": true,
		"eth_getTransactionByHash": true, "eth_getTransactionReceipt": true, "eth_getTransactionByBlockHashAndIndex": true},
	chain.Solana: {"getGenesisHash": true, "getTransaction": true, "getBlock": true},
}

// rpcCacheKey returns the cache key when the call may be cacheable
// (the final decision needs the result).
func (r *Router) rpcCacheKey(req jsonrpc.Request) (string, bool) {
	if r.cache == nil || req.IsNotification() || !rpcCacheable[r.Spec.Kind][req.Method] {
		return "", false
	}
	return "rpc|" + req.Method + "|" + canonicalJSON(req.Params), true
}

func canonicalJSON(raw json.RawMessage) string {
	if len(bytes.TrimSpace(raw)) == 0 {
		return "[]"
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return string(raw)
	}
	b, err := json.Marshal(v) // map keys come out sorted
	if err != nil {
		return string(raw)
	}
	return string(b)
}

func (r *Router) cacheGet(key string) (cache.Entry, bool) {
	e, ok := r.cache.Get(key, time.Now())
	result := "miss"
	if ok {
		result = "hit"
	}
	metrics.CacheRequests.WithLabelValues(r.Name, result).Inc()
	return e, ok
}

func (r *Router) cacheGetRPC(key string, req jsonrpc.Request) ([]byte, bool) {
	e, ok := r.cacheGet(key)
	if !ok {
		return nil, false
	}
	return jsonrpc.ResultResponse(req, e.Body), true
}

// cachePutRPC stores the result of a successful response when the rules
// allow it.
func (r *Router) cachePutRPC(key string, req jsonrpc.Request, resp []byte) {
	if r.cache == nil || resp == nil {
		return
	}
	pr, ok := jsonrpc.ParseResponse(resp)
	if !ok || pr.Error != nil || !pr.HasResult || isNull(pr.Result) {
		return
	}
	d := r.rpcDecide(req, pr.Result, r.head(time.Now()))
	if !d.ok {
		return
	}
	r.cache.Set(key, cache.Entry{Body: pr.Result, Status: http.StatusOK, Expires: expiry(d)})
}

func expiry(d decision) time.Time {
	if d.ttl == 0 {
		return time.Time{}
	}
	return time.Now().Add(d.ttl)
}

func isNull(b json.RawMessage) bool { return bytes.Equal(bytes.TrimSpace(b), []byte("null")) }

func params(raw json.RawMessage) []json.RawMessage {
	var p []json.RawMessage
	_ = json.Unmarshal(raw, &p)
	return p
}

// deep reports whether height h is at least safe_depth below head.
func (r *Router) deep(h, head uint64) bool {
	return head > 0 && h+r.Cfg.Cache.SafeDepth <= head
}

func (r *Router) rpcDecide(req jsonrpc.Request, result json.RawMessage, head uint64) decision {
	p := params(req.Params)
	arg := func(i int) string {
		if i < len(p) {
			return strings.TrimSpace(string(p[i]))
		}
		return ""
	}
	switch r.Spec.Kind {
	case chain.Bitcoin:
		switch req.Method {
		case "getblock": // only the raw form: verbose output has confirmations
			if v := arg(1); v == "0" || v == "false" {
				return forever
			}
		case "getblockheader":
			if arg(1) == "false" {
				return forever
			}
		case "getrawtransaction":
			if v := arg(1); v != "" && v != "0" && v != "false" && v != "null" {
				return never // verbose output has confirmations
			}
			if b := arg(2); b != "" && b != "null" {
				return forever // pinned to a block: the confirmed bytes
			}
			return decision{ok: true, ttl: r.Cfg.Cache.TxHexTTL}
		case "getblockhash":
			if h, err := strconv.ParseUint(arg(0), 10, 64); err == nil && r.deep(h, head) {
				return forever
			}
		}
	case chain.EVM:
		switch req.Method {
		case "eth_chainId", "eth_getBlockByHash", "eth_getTransactionByBlockHashAndIndex":
			return forever
		case "eth_getBlockByNumber":
			var tag string
			if json.Unmarshal(p0(p), &tag) == nil {
				if n, err := strconv.ParseUint(strings.TrimPrefix(tag, "0x"), 16, 64); err == nil && strings.HasPrefix(tag, "0x") && r.deep(n, head) {
					return forever
				}
			}
		case "eth_getTransactionByHash", "eth_getTransactionReceipt":
			var tx struct {
				BlockNumber *string `json:"blockNumber"`
			}
			if json.Unmarshal(result, &tx) == nil && tx.BlockNumber != nil {
				if n, err := strconv.ParseUint(strings.TrimPrefix(*tx.BlockNumber, "0x"), 16, 64); err == nil && r.deep(n, head) {
					return forever
				}
			}
		}
	case chain.Solana:
		switch req.Method {
		case "getGenesisHash":
			return forever
		case "getTransaction", "getBlock":
			// These default to "finalized", which cannot roll back.
			var cfg struct {
				Commitment string `json:"commitment"`
			}
			if len(p) > 1 {
				_ = json.Unmarshal(p[1], &cfg)
			}
			if cfg.Commitment == "" || cfg.Commitment == "finalized" {
				return forever
			}
		}
	}
	return never
}

func p0(p []json.RawMessage) json.RawMessage {
	if len(p) == 0 {
		return nil
	}
	return p[0]
}

// ---- Esplora REST ----

type restCategory int

const (
	restNone        restCategory = iota
	restTx                       // /tx/{txid}: depends on status in the body
	restTxHex                    // /tx/{txid}/hex|raw
	restBlock                    // /block/{hash}[/...]: content addressed
	restBlockHeight              // /block-height/{h}
	restHistoryPage              // /address/{a}/txs/chain/{cursor}
	restAddress                  // mutable address views
)

type restRuleT struct {
	maybe bool
	cat   restCategory
	arg   string
}

var restPatterns = []struct {
	re  *regexp.Regexp
	cat restCategory
}{
	{regexp.MustCompile(`^/tx/[0-9a-f]{64}$`), restTx},
	{regexp.MustCompile(`^/tx/[0-9a-f]{64}/(hex|raw)$`), restTxHex},
	{regexp.MustCompile(`^/block/[0-9a-f]{64}(/(header|raw|txids|txs|txs/\d+|txid/\d+))?$`), restBlock},
	{regexp.MustCompile(`^/block-height/(\d+)$`), restBlockHeight},
	{regexp.MustCompile(`^/(address|scripthash)/[^/]+/txs/chain/[0-9a-f]{64}$`), restHistoryPage},
	{regexp.MustCompile(`^/(address|scripthash)/[^/]+(/txs|/txs/chain|/txs/mempool|/utxo)?$`), restAddress},
}

// restRule classifies a GET path. Never cached: /tx/{id}/status,
// /tx/{id}/outspend(s), /block/{hash}/status, tip and mempool endpoints.
func (r *Router) restRule(p string) restRuleT {
	if r.cache == nil || r.Spec.Kind != chain.Bitcoin {
		return restRuleT{}
	}
	for _, rp := range restPatterns {
		if m := rp.re.FindStringSubmatch(p); m != nil {
			if rp.cat == restAddress && r.Cfg.Cache.AddressTTL <= 0 {
				return restRuleT{}
			}
			arg := ""
			if len(m) > 1 {
				arg = m[1]
			}
			return restRuleT{maybe: true, cat: rp.cat, arg: arg}
		}
	}
	return restRuleT{}
}

func (r *Router) restDecide(rule restRuleT, body []byte, head uint64) decision {
	c := r.Cfg.Cache
	switch rule.cat {
	case restTx:
		var tx struct {
			Status struct {
				Confirmed   bool   `json:"confirmed"`
				BlockHeight uint64 `json:"block_height"`
			} `json:"status"`
		}
		if json.Unmarshal(body, &tx) == nil && tx.Status.Confirmed && r.deep(tx.Status.BlockHeight, head) {
			return forever
		}
	case restTxHex:
		return decision{ok: true, ttl: c.TxHexTTL}
	case restBlock:
		return forever
	case restBlockHeight:
		if h, err := strconv.ParseUint(rule.arg, 10, 64); err == nil && r.deep(h, head) {
			return forever
		}
	case restHistoryPage:
		return decision{ok: true, ttl: c.HistoryTTL}
	case restAddress:
		return decision{ok: true, ttl: c.AddressTTL}
	case restNone:
	}
	return never
}

func (r *Router) cachePutREST(key string, rule restRuleT, status int, hdr http.Header, body []byte) {
	if status != http.StatusOK || body == nil {
		return
	}
	d := r.restDecide(rule, body, r.head(time.Now()))
	if !d.ok {
		return
	}
	r.cache.Set(key, cache.Entry{Body: body, Status: status, ContentType: hdr.Get("Content-Type"), Expires: expiry(d)})
}

// FlushCache empties this chain's cache.
func (r *Router) FlushCache() {
	if r.cache != nil {
		r.cache.Flush()
	}
}
