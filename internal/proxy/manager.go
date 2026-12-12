package proxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/lictl/coin-proxy/internal/chain"
	"github.com/lictl/coin-proxy/internal/config"
	"github.com/lictl/coin-proxy/internal/upstream"
)

// Manager owns the routers and applies configuration changes (file reloads
// and admin API edits) without dropping upstream state.
type Manager struct {
	ctx    context.Context // parent of all background probing
	path   string
	client *http.Client

	mu      sync.RWMutex
	cfg     *config.Config
	routers map[string]*Router
	modTime time.Time
}

// NewManager loads the config file and starts health probing. Background
// probes stop when ctx ends or Close is called.
func NewManager(ctx context.Context, path string) (*Manager, error) {
	m := &Manager{ctx: ctx, path: path, routers: map[string]*Router{}, client: newHTTPClient()}
	if err := m.Reload(); err != nil {
		return nil, err
	}
	return m, nil
}

func newHTTPClient() *http.Client {
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	return &http.Client{
		Transport: tr,
		// Never follow redirects silently to another host with our headers.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// Config returns the active config (read-only).
func (m *Manager) Config() *config.Config {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cfg
}

// Router returns the router for a chain name.
func (m *Manager) Router(name string) *Router {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.routers[name]
}

// Routers returns all routers sorted by name.
func (m *Manager) Routers() []*Router {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*Router, 0, len(m.routers))
	for _, r := range m.routers {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b *Router) int {
		if a.Name < b.Name {
			return -1
		}
		return 1
	})
	return out
}

// Reload re-reads the config file and reconciles routers and upstreams.
// Unchanged upstreams keep their learned state.
func (m *Manager) Reload() error {
	st, err := os.Stat(m.path)
	if err != nil {
		return err
	}
	cfg, err := config.Load(m.path)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.modTime = st.ModTime()
	return m.applyLocked(cfg)
}

func (m *Manager) applyLocked(cfg *config.Config) error {
	next := map[string]*Router{}
	var started []*Router
	for _, cc := range cfg.Chains {
		old := m.routers[cc.Name]
		var prev []*upstream.Upstream
		if old != nil && old.Cfg.Kind == cc.Kind {
			prev = old.Upstreams()
		}
		ups := m.buildUpstreams(cc, cfg.Defaults, prev)
		if old != nil && sameChainSettings(old.Cfg, cc) && old.defaults == cfg.Defaults {
			old.setUpstreams(ups)
			next[cc.Name] = old
			continue
		}
		r, err := newRouter(cc, cfg.Defaults, ups)
		if err != nil {
			for _, s := range started {
				s.stop()
			}
			return err
		}
		next[cc.Name] = r
		started = append(started, r)
	}
	for name, old := range m.routers {
		if next[name] != old {
			old.stop()
		}
	}
	for _, r := range started {
		r.start(m.ctx)
	}
	m.routers, m.cfg = next, cfg
	slog.Info("configuration applied", "chains", len(next))
	return nil
}

func sameChainSettings(a, b config.Chain) bool {
	a.Upstreams, b.Upstreams = nil, nil
	return fmt.Sprint(a) == fmt.Sprint(b)
}

func (m *Manager) buildUpstreams(cc config.Chain, d config.Defaults, prev []*upstream.Upstream) []*upstream.Upstream {
	spec, err := chain.For(cc.Kind)
	if err != nil {
		return nil
	}
	opts := upstream.Options{FailureThreshold: d.FailureThreshold, UnsupportedTTL: d.UnsupportedTTL, MaxResponseBytes: d.MaxResponseBytes}
	out := make([]*upstream.Upstream, 0, len(cc.Upstreams))
	for _, uc := range cc.Upstreams {
		i := slices.IndexFunc(prev, func(u *upstream.Upstream) bool { return u.Name == uc.Name && u.SameConfig(uc) })
		if i >= 0 {
			out = append(out, prev[i])
			continue
		}
		out = append(out, upstream.New(cc.Name, uc, spec, opts, m.client))
	}
	return out
}

// WatchFile polls the config file and reloads on change until ctx ends.
func (m *Manager) WatchFile(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		st, err := os.Stat(m.path)
		if err != nil {
			continue
		}
		m.mu.RLock()
		changed := !st.ModTime().Equal(m.modTime)
		m.mu.RUnlock()
		if changed {
			if err := m.Reload(); err != nil {
				slog.Error("config reload failed; keeping previous config", "err", err)
				m.mu.Lock()
				m.modTime = st.ModTime() // don't spin on a broken file
				m.mu.Unlock()
			}
		}
	}
}

// ProbeAll runs one probe round on every chain (used at startup).
func (m *Manager) ProbeAll(ctx context.Context) {
	var wg sync.WaitGroup
	for _, r := range m.Routers() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.ProbeAll(ctx)
		}()
	}
	wg.Wait()
}

// Close stops all probers.
func (m *Manager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, r := range m.routers {
		r.stop()
	}
}

// ---- runtime edits (admin API) ----
// These change the in-memory config only. Edit the file for durable changes:
// the next file reload replaces runtime edits.

var errNotFound = errors.New("not found")

// AddUpstream adds or replaces an upstream on a chain.
func (m *Manager) AddUpstream(chainName string, uc config.Upstream) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cfg := cloneConfig(m.cfg)
	i := slices.IndexFunc(cfg.Chains, func(c config.Chain) bool { return c.Name == chainName })
	if i < 0 {
		return errNotFound
	}
	uc.ApplyDefaults(&cfg.Defaults)
	if err := uc.Validate(); err != nil {
		return err
	}
	ch := &cfg.Chains[i]
	if j := slices.IndexFunc(ch.Upstreams, func(u config.Upstream) bool { return u.Name == uc.Name }); j >= 0 {
		ch.Upstreams[j] = uc
	} else {
		ch.Upstreams = append(ch.Upstreams, uc)
	}
	if err := m.applyLocked(cfg); err != nil {
		return err
	}
	// Probe the new upstream right away so it becomes usable quickly.
	if r := m.routers[chainName]; r != nil {
		for _, u := range r.Upstreams() {
			if u.Name == uc.Name {
				go u.Probe(m.ctx, r.Cfg)
			}
		}
	}
	return nil
}

// RemoveUpstream removes an upstream from a chain.
func (m *Manager) RemoveUpstream(chainName, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cfg := cloneConfig(m.cfg)
	i := slices.IndexFunc(cfg.Chains, func(c config.Chain) bool { return c.Name == chainName })
	if i < 0 {
		return errNotFound
	}
	ch := &cfg.Chains[i]
	n := len(ch.Upstreams)
	ch.Upstreams = slices.DeleteFunc(ch.Upstreams, func(u config.Upstream) bool { return u.Name == name })
	if len(ch.Upstreams) == n {
		return errNotFound
	}
	return m.applyLocked(cfg)
}

// FindUpstream looks up a live upstream.
func (m *Manager) FindUpstream(chainName, name string) *upstream.Upstream {
	r := m.Router(chainName)
	if r == nil {
		return nil
	}
	for _, u := range r.Upstreams() {
		if u.Name == name {
			return u
		}
	}
	return nil
}

func cloneConfig(c *config.Config) *config.Config {
	n := *c
	n.Chains = make([]config.Chain, len(c.Chains))
	for i, ch := range c.Chains {
		ch.Upstreams = slices.Clone(ch.Upstreams)
		n.Chains[i] = ch
	}
	return &n
}
