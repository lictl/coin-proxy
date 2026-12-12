package upstream

import (
	"net/http"
	"testing"
	"time"

	"github.com/lictl/coin-proxy/internal/chain"
	"github.com/lictl/coin-proxy/internal/config"
)

func newTestUpstream(t *testing.T, cfg config.Upstream) *Upstream {
	t.Helper()
	cfg.Name, cfg.URL, cfg.Protocol = "u", "http://127.0.0.1:1", ProtoJSONRPC
	cfg.ApplyDefaults(&config.Defaults{UpstreamTimeout: time.Second})
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	spec, _ := chain.For("evm")
	return New("c", cfg, spec, Options{FailureThreshold: 3, UnsupportedTTL: time.Hour, MaxResponseBytes: 1 << 20}, http.DefaultClient)
}

func TestQuotaErrorSkipsUntilWindowReset(t *testing.T) {
	u := newTestUpstream(t, config.Upstream{Quota: config.Quota{Period: "24h"}})
	now := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	for range 5 {
		u.record("m", Outcome{Kind: OK}, time.Millisecond, now)
	}
	u.record("m", Outcome{Kind: QuotaExceeded, Msg: "daily limit"}, 0, now)
	if u.Usable("m", ProtoJSONRPC, now.Add(time.Hour)) {
		t.Fatal("usable with exhausted quota")
	}
	if st := u.State(now.Add(time.Hour)); st != "quota_exhausted" {
		t.Fatalf("state %s", st)
	}
	q := u.QuotaSnapshot(now)
	if q.Learned != 6 || !q.ResetAt.Equal(time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("quota %+v", q)
	}
	// The breaker is not involved: a quota answer is not a failure.
	if u.Snapshot(now).ErrorRate != 0 {
		t.Fatal("quota error counted as failure")
	}
	next := time.Date(2026, 12, 13, 0, 0, 1, 0, time.UTC)
	if !u.Usable("m", ProtoJSONRPC, next) {
		t.Fatal("not usable after the window reset")
	}
	if q := u.QuotaSnapshot(next); q.Used != 0 {
		t.Fatalf("usage not reset: %+v", q)
	}
}

func TestConfiguredQuotaStopsProactively(t *testing.T) {
	u := newTestUpstream(t, config.Upstream{Quota: config.Quota{Period: "monthly", Calls: 3}})
	now := time.Date(2026, 2, 27, 12, 0, 0, 0, time.UTC)
	for range 3 {
		if !u.Usable("m", ProtoJSONRPC, now) {
			t.Fatal("stopped early")
		}
		u.record("m", Outcome{Kind: OK}, time.Millisecond, now)
	}
	if u.Usable("m", ProtoJSONRPC, now) {
		t.Fatal("used beyond the configured quota")
	}
	if r := u.QuotaSnapshot(now).Remaining; r == nil || *r != 0 {
		t.Fatalf("remaining = %v", r)
	}
	if !u.Usable("m", ProtoJSONRPC, time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatal("not usable in the next month")
	}
}

func TestRetryOnStatusIsPolicyNotFailure(t *testing.T) {
	u := newTestUpstream(t, config.Upstream{RetryOnStatus: []int{400}})
	o := u.Adjust(Outcome{Kind: OK, Status: 400}, []byte("invalid address"))
	if o.Kind != CannotServe || !o.Policy {
		t.Fatalf("outcome %+v", o)
	}
	now := time.Now()
	for range 10 {
		u.record("", o, time.Millisecond, now)
	}
	s := u.Snapshot(now)
	if s.State != "healthy" || s.ErrorRate != 0 || s.Rejections != 10 {
		t.Fatalf("status %+v", s)
	}
	// Other statuses pass through untouched.
	if o := u.Adjust(Outcome{Kind: OK, Status: 404}, nil); o.Kind != OK {
		t.Fatalf("404 changed to %s", o.Kind)
	}
}

func TestQuotaErrorPatterns(t *testing.T) {
	u := newTestUpstream(t, config.Upstream{Quota: config.Quota{ErrorPatterns: []string{"plan allowance used"}}})
	o := u.Adjust(Outcome{Kind: OK, Status: 200, Msg: "rpc error -32000: Plan allowance used"}, []byte(`{"error":{"message":"Plan allowance used"}}`))
	if o.Kind != QuotaExceeded {
		t.Fatalf("got %s", o.Kind)
	}
	// A normal success that happens to contain the words is untouched.
	if o := u.Adjust(Outcome{Kind: OK, Status: 200}, []byte(`{"result":"plan allowance used"}`)); o.Kind != OK {
		t.Fatalf("success reclassified: %s", o.Kind)
	}
}

func TestPeriodWindows(t *testing.T) {
	p, _ := config.ParsePeriod("24h")
	s, e := p.Window(time.Date(2026, 12, 12, 23, 59, 0, 0, time.UTC))
	if !s.Equal(time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)) || !e.Equal(time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("daily window %s – %s", s, e)
	}
	m, _ := config.ParsePeriod("monthly")
	s, e = m.Window(time.Date(2026, 12, 31, 23, 0, 0, 0, time.UTC))
	if !s.Equal(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) || !e.Equal(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("monthly window %s – %s", s, e)
	}
	if _, err := config.ParsePeriod("10s"); err == nil {
		t.Fatal("sub-minute period accepted")
	}
}
