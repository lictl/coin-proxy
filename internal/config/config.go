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
	Upstreams   []Upstream `yaml:"upstreams" json:"upstreams"`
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
		for j := range ch.Upstreams {
			ch.Upstreams[j].ApplyDefaults(d)
		}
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
	return nil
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
