// Package config loads and validates the coin-proxy YAML configuration.
package config

import (
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the root of the configuration file.
type Config struct {
	Server   Server   `yaml:"server" json:"server"`
	Admin    Admin    `yaml:"admin" json:"admin"`
	Defaults Defaults `yaml:"defaults" json:"defaults"`
	Chains   []Chain  `yaml:"chains" json:"chains"`
}

// Server configures the public proxy listener.
type Server struct {
	Listen         string        `yaml:"listen" json:"listen"`
	APIKeys        []string      `yaml:"api_keys" json:"-"`
	CORS           bool          `yaml:"cors" json:"cors"`
	MaxBodyBytes   int64         `yaml:"max_body_bytes" json:"max_body_bytes"`
	RequestTimeout time.Duration `yaml:"request_timeout" json:"request_timeout"`
}

// Admin configures the admin/metrics listener.
type Admin struct {
	Listen string `yaml:"listen" json:"listen"`
	Token  string `yaml:"token" json:"-"`
}

// Defaults holds tuning knobs shared by every chain.
type Defaults struct {
	HealthInterval   time.Duration `yaml:"health_interval" json:"health_interval"`
	MaxAttempts      int           `yaml:"max_attempts" json:"max_attempts"`
	MaxQueueWait     time.Duration `yaml:"max_queue_wait" json:"max_queue_wait"`
	UpstreamTimeout  time.Duration `yaml:"upstream_timeout" json:"upstream_timeout"`
	FailureThreshold int           `yaml:"failure_threshold" json:"failure_threshold"`
	UnsupportedTTL   time.Duration `yaml:"unsupported_ttl" json:"unsupported_ttl"`
	MaxResponseBytes int64         `yaml:"max_response_bytes" json:"max_response_bytes"`
}

// Chain is one logical network served at /{name}.
type Chain struct {
	Name        string     `yaml:"name" json:"name"`
	Kind        string     `yaml:"kind" json:"kind"`
	ChainID     uint64     `yaml:"chain_id" json:"chain_id,omitempty"`
	GenesisHash string     `yaml:"genesis_hash" json:"genesis_hash,omitempty"`
	Network     string     `yaml:"network" json:"network,omitempty"`
	MaxBlockLag uint64     `yaml:"max_block_lag" json:"max_block_lag,omitempty"`
	MaxAttempts int        `yaml:"max_attempts" json:"max_attempts,omitempty"`
	Cache       Cache      `yaml:"cache" json:"cache"`
	Broadcast   Broadcast  `yaml:"broadcast" json:"broadcast"`
	Upstreams   []Upstream `yaml:"upstreams" json:"upstreams"`
}

// Cache configures the per-chain response cache. Only answers that cannot
// change are cached forever; a few append-only or practically-stable
// answers get a TTL. See README "Response cache" for the exact rules.
type Cache struct {
	Enabled       bool  `yaml:"enabled" json:"enabled"`
	MaxBytes      int64 `yaml:"max_bytes" json:"max_bytes,omitempty"`
	MaxEntryBytes int64 `yaml:"max_entry_bytes" json:"max_entry_bytes,omitempty"`
	// SafeDepth: data at least this many blocks below the head is treated
	// as final (reorg-safe). Defaults: bitcoin 6, evm 64.
	SafeDepth uint64 `yaml:"safe_depth" json:"safe_depth,omitempty"`
	// TxHexTTL: raw tx hex whose confirmation state is unknown (Esplora
	// /tx/{id}/hex, getrawtransaction without blockhash). The txid fixes
	// the content except for witness malleation before confirmation.
	TxHexTTL time.Duration `yaml:"tx_hex_ttl" json:"tx_hex_ttl,omitempty"`
	// HistoryTTL: Esplora /address/{a}/txs/chain/{cursor} pages (older
	// history below a cursor; changes only on reorg).
	HistoryTTL time.Duration `yaml:"history_ttl" json:"history_ttl,omitempty"`
	// AddressTTL: mutable address views (/address/{a}, /txs, /utxo,
	// /txs/mempool). 0 disables caching them.
	AddressTTL time.Duration `yaml:"address_ttl" json:"address_ttl,omitempty"`
}

// Broadcast configures transaction submission fan-out.
type Broadcast struct {
	// Fanout: how many upstreams receive each broadcast, best first.
	// 0 means all usable upstreams.
	Fanout int `yaml:"fanout" json:"fanout,omitempty"`
	// InterceptRPC also fans out the chain's JSON-RPC send method
	// (sendrawtransaction, eth_sendRawTransaction, sendTransaction).
	InterceptRPC bool `yaml:"intercept_rpc" json:"intercept_rpc,omitempty"`
}

// Quota is a periodic call allowance (e.g. a daily plan limit).
type Quota struct {
	// Period: a duration such as "24h" (windows are whole multiples of it
	// counted in UTC, so "24h" resets at 00:00 UTC), or "monthly" (1st of
	// the month, UTC). Default 24h.
	Period string `yaml:"period" json:"period,omitempty"`
	// Calls: allowance per period; 0 = unknown (only learned from errors).
	Calls int64 `yaml:"calls" json:"calls,omitempty"`
	// ErrorPatterns: extra regular expressions that mark quota exhaustion.
	ErrorPatterns []string `yaml:"error_patterns" json:"error_patterns,omitempty"`
}

// Upstream is one node/provider endpoint.
type Upstream struct {
	Name     string            `yaml:"name" json:"name"`
	URL      string            `yaml:"url" json:"url"`
	Protocol string            `yaml:"protocol" json:"protocol,omitempty"` // auto | jsonrpc | rest
	Headers  map[string]string `yaml:"headers" json:"headers,omitempty"`
	Weight   float64           `yaml:"weight" json:"weight,omitempty"`
	// Priority: lower is preferred. Higher tiers are used only when all
	// lower tiers are unavailable or throttled.
	Priority     int           `yaml:"priority" json:"priority,omitempty"`
	RateLimit    RateLimit     `yaml:"rate_limit" json:"rate_limit,omitempty"`
	Batch        string        `yaml:"batch" json:"batch,omitempty"` // auto | true | false
	MaxBatch     int           `yaml:"max_batch" json:"max_batch,omitempty"`
	Methods      Methods       `yaml:"methods" json:"methods,omitempty"`
	Timeout      time.Duration `yaml:"timeout" json:"timeout,omitempty"`
	HealthPath   string        `yaml:"health_path" json:"health_path,omitempty"`
	ProbeMethods *bool         `yaml:"probe_methods" json:"probe_methods,omitempty"`
	Disabled     bool          `yaml:"disabled" json:"disabled,omitempty"`
	// RetryOnStatus: HTTP statuses that are this provider's policy answer
	// rather than the truth (e.g. 400 for addresses it cannot parse). They
	// are retried on another upstream without penalising this one.
	RetryOnStatus []int `yaml:"retry_on_status" json:"retry_on_status,omitempty"`
	Quota         Quota `yaml:"quota" json:"quota,omitempty"`
}

// RateLimit is a token bucket. RPS 0 means "unknown": the proxy learns a
// limit when the upstream starts answering 429.
type RateLimit struct {
	RPS   float64 `yaml:"rps" json:"rps,omitempty"`
	Burst int     `yaml:"burst" json:"burst,omitempty"`
}

// Methods restricts which methods an upstream receives. Entries may end
// with "*" to match a prefix (e.g. "debug_*").
type Methods struct {
	Allow []string `yaml:"allow" json:"allow,omitempty"`
	Deny  []string `yaml:"deny" json:"deny,omitempty"`
}

// Allowed reports whether method passes the allow/deny lists.
func (m Methods) Allowed(method string) bool {
	if method == "" {
		return true
	}
	for _, d := range m.Deny {
		if matchMethod(d, method) {
			return false
		}
	}
	if len(m.Allow) == 0 {
		return true
	}
	for _, a := range m.Allow {
		if matchMethod(a, method) {
			return true
		}
	}
	return false
}

func matchMethod(pattern, method string) bool {
	if p, ok := strings.CutSuffix(pattern, "*"); ok {
		return strings.HasPrefix(method, p)
	}
	return pattern == method
}

var (
	envRe  = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)
	nameRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)
)

// Load reads, expands ${ENV} references, applies defaults and validates.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: path is the operator's -config flag
	if err != nil {
		return nil, err
	}
	return Parse(raw)
}

// Parse is Load without the file read.
func Parse(raw []byte) (*Config, error) {
	expanded := envRe.ReplaceAllStringFunc(string(raw), func(m string) string {
		return os.Getenv(envRe.FindStringSubmatch(m)[1])
	})
	var c Config
	dec := yaml.NewDecoder(strings.NewReader(expanded))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	c.ApplyDefaults()
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// ApplyDefaults fills zero values.
func (c *Config) ApplyDefaults() {
	if c.Server.Listen == "" {
		c.Server.Listen = ":8545"
	}
	if c.Server.MaxBodyBytes == 0 {
		c.Server.MaxBodyBytes = 5 << 20
	}
	if c.Server.RequestTimeout == 0 {
		c.Server.RequestTimeout = 60 * time.Second
	}
	if c.Admin.Listen == "" {
		c.Admin.Listen = "127.0.0.1:9545"
	}
	d := &c.Defaults
	if d.HealthInterval == 0 {
		d.HealthInterval = 15 * time.Second
	}
	if d.MaxAttempts == 0 {
		d.MaxAttempts = 3
	}
	if d.MaxQueueWait == 0 {
		d.MaxQueueWait = 2 * time.Second
	}
	if d.UpstreamTimeout == 0 {
		d.UpstreamTimeout = 15 * time.Second
	}
	if d.FailureThreshold == 0 {
		d.FailureThreshold = 3
	}
	if d.UnsupportedTTL == 0 {
		d.UnsupportedTTL = time.Hour
	}
	if d.MaxResponseBytes == 0 {
		d.MaxResponseBytes = 64 << 20
	}
	for i := range c.Chains {
		ch := &c.Chains[i]
		ch.Kind = strings.ToLower(ch.Kind)
		if ch.MaxAttempts == 0 {
			ch.MaxAttempts = d.MaxAttempts
		}
		ch.Cache.applyDefaults(ch.Kind)
		for j := range ch.Upstreams {
			ch.Upstreams[j].ApplyDefaults(d)
		}
	}
}

func (c *Cache) applyDefaults(kind string) {
	if c.MaxBytes == 0 {
		c.MaxBytes = 64 << 20
	}
	if c.MaxEntryBytes == 0 {
		c.MaxEntryBytes = 2 << 20
	}
	if c.SafeDepth == 0 {
		switch kind {
		case "bitcoin":
			c.SafeDepth = 6
		default:
			c.SafeDepth = 64
		}
	}
	if c.TxHexTTL == 0 {
		c.TxHexTTL = 10 * time.Minute
	}
	if c.HistoryTTL == 0 {
		c.HistoryTTL = 2 * time.Minute
	}
}

// ApplyDefaults fills zero values of a single upstream.
func (u *Upstream) ApplyDefaults(d *Defaults) {
	u.Protocol = strings.ToLower(u.Protocol)
	if u.Protocol == "" {
		u.Protocol = "auto"
	}
	u.Batch = strings.ToLower(u.Batch)
	if u.Batch == "" {
		u.Batch = "auto"
	}
	if u.Weight <= 0 {
		u.Weight = 1
	}
	if u.MaxBatch <= 0 {
		u.MaxBatch = 100
	}
	if u.Timeout == 0 {
		u.Timeout = d.UpstreamTimeout
	}
	if u.Quota.Period == "" {
		u.Quota.Period = "24h"
	}
}

// Validate checks the configuration for mistakes.
func (c *Config) Validate() error {
	seen := map[string]bool{}
	for _, ch := range c.Chains {
		if !nameRe.MatchString(ch.Name) {
			return fmt.Errorf("chain %q: invalid name", ch.Name)
		}
		if ch.Name == "healthz" || ch.Name == "admin" || ch.Name == "metrics" {
			return fmt.Errorf("chain %q: reserved name", ch.Name)
		}
		if seen[ch.Name] {
			return fmt.Errorf("chain %q: duplicate name", ch.Name)
		}
		seen[ch.Name] = true
		switch ch.Kind {
		case "evm", "solana", "bitcoin":
		default:
			return fmt.Errorf("chain %q: kind must be evm, solana or bitcoin, got %q", ch.Name, ch.Kind)
		}
		if ch.Broadcast.Fanout < 0 {
			return fmt.Errorf("chain %q: broadcast.fanout must not be negative", ch.Name)
		}
		if ch.Cache.MaxBytes < 0 || ch.Cache.MaxEntryBytes < 0 || ch.Cache.AddressTTL < 0 {
			return fmt.Errorf("chain %q: cache sizes and TTLs must not be negative", ch.Name)
		}
		ups := map[string]bool{}
		for _, u := range ch.Upstreams {
			if err := u.Validate(); err != nil {
				return fmt.Errorf("chain %q: %w", ch.Name, err)
			}
			if ups[u.Name] {
				return fmt.Errorf("chain %q: duplicate upstream %q", ch.Name, u.Name)
			}
			ups[u.Name] = true
		}
	}
	return nil
}

// Validate checks one upstream.
func (u *Upstream) Validate() error {
	if !nameRe.MatchString(u.Name) {
		return fmt.Errorf("upstream %q: invalid name", u.Name)
	}
	p, err := url.Parse(u.URL)
	if err != nil || (p.Scheme != "http" && p.Scheme != "https") || p.Host == "" {
		return fmt.Errorf("upstream %q: url must be http(s)://host[/path]", u.Name)
	}
	switch u.Protocol {
	case "auto", "jsonrpc", "rest":
	default:
		return fmt.Errorf("upstream %q: protocol must be auto, jsonrpc or rest", u.Name)
	}
	switch u.Batch {
	case "auto", "true", "false":
	default:
		return fmt.Errorf("upstream %q: batch must be auto, true or false", u.Name)
	}
	if u.RateLimit.RPS < 0 || u.RateLimit.Burst < 0 {
		return fmt.Errorf("upstream %q: rate_limit must not be negative", u.Name)
	}
	for _, st := range u.RetryOnStatus {
		if st < 400 || st > 499 || st == 429 {
			return fmt.Errorf("upstream %q: retry_on_status accepts 4xx codes other than 429, got %d", u.Name, st)
		}
	}
	if _, err := ParsePeriod(u.Quota.Period); err != nil {
		return fmt.Errorf("upstream %q: quota.period: %w", u.Name, err)
	}
	if u.Quota.Calls < 0 {
		return fmt.Errorf("upstream %q: quota.calls must not be negative", u.Name)
	}
	for _, p := range u.Quota.ErrorPatterns {
		if _, err := regexp.Compile(p); err != nil {
			return fmt.Errorf("upstream %q: quota.error_patterns: %w", u.Name, err)
		}
	}
	return nil
}

// Period is a quota window: fixed-length (aligned like time.Truncate, so
// whole days start at 00:00 UTC) or a calendar month in UTC.
type Period struct {
	Every   time.Duration
	Monthly bool
}

// ParsePeriod parses "monthly" or a Go duration of at least one minute.
func ParsePeriod(s string) (Period, error) {
	if s == "" {
		return Period{Every: 24 * time.Hour}, nil
	}
	if strings.EqualFold(s, "monthly") {
		return Period{Monthly: true}, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return Period{}, err
	}
	if d < time.Minute {
		return Period{}, fmt.Errorf("period must be at least 1m, got %s", d)
	}
	return Period{Every: d}, nil
}

// Window returns the start and end of the window containing t.
func (p Period) Window(t time.Time) (time.Time, time.Time) {
	t = t.UTC()
	if p.Monthly {
		start := time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
		return start, start.AddDate(0, 1, 0)
	}
	start := t.Truncate(p.Every)
	return start, start.Add(p.Every)
}

// RedactURL hides credentials and API keys: only scheme and host remain.
func RedactURL(raw string) string {
	p, err := url.Parse(raw)
	if err != nil {
		return "invalid-url"
	}
	s := p.Scheme + "://" + p.Host
	if p.Path != "" && p.Path != "/" {
		s += "/…"
	}
	return s
}
