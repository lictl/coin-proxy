package proxy

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lictl/coin-proxy/internal/upstream"
)

func TestRestTemplate(t *testing.T) {
	h := strings.Repeat("ab", 32)
	cases := map[string]string{
		"/tx/" + h:                                         "/tx/:hash",
		"/tx/" + h + "/outspend/3":                         "/tx/:hash/outspend/:n",
		"/address/bc1qxyz/txs/chain/" + h:                  "/address/:addr/txs/chain/:hash",
		"/address/1BoatSLRHtKNngkdXEeobR76b53LETtpyT/utxo": "/address/:addr/utxo",
		"/scripthash/" + h + "/txs":                        "/scripthash/:hash/txs",
		"/block-height/800000":                             "/block-height/:n",
		"/blocks/tip/height":                               "/blocks/tip/height",
		"/" + strings.Repeat("z", 40):                      "/:id",
	}
	for in, want := range cases {
		if got := restTemplate(in); got != want {
			t.Errorf("%s: got %s, want %s", in, got, want)
		}
	}
	if pagingKey("/address/bc1q/txs/chain/"+h) != "address/bc1q" || pagingKey("/tx/"+h) != "" {
		t.Error("pagingKey")
	}
}

func TestLabelSetBounded(t *testing.T) {
	var l labelSet
	if l.label("/never-worked", false) != "other" {
		t.Fatal("failed route got its own label")
	}
	for i := range maxRouteLabels + 50 {
		l.label(fmt.Sprintf("/r%d", i), true)
	}
	if l.label("/r10", false) != "/r10" || l.label(fmt.Sprintf("/r%d", maxRouteLabels+10), true) != "other" {
		t.Fatal("label set not bounded")
	}
}

func TestAddressPagingIsSticky(t *testing.T) {
	ok := func(w http.ResponseWriter, r *http.Request) bool {
		if strings.HasPrefix(r.URL.Path, "/address/") {
			_, _ = fmt.Fprint(w, `[]`)
			return true
		}
		return false
	}
	ups := []*esplora{newEsplora(t, ok), newEsplora(t, ok), newEsplora(t, ok)}
	m := managerFromYAML(t, fmt.Sprintf(`
defaults: {health_interval: 1h}
chains:
  - name: btc
    kind: bitcoin
    upstreams: [{name: a, url: %q}, {name: b, url: %q}, {name: c, url: %q}]
`, ups[0].srv.URL, ups[1].srv.URL, ups[2].srv.URL))
	h := PublicHandler(m)
	served := func(addr string) []int {
		out := make([]int, 0, len(ups))
		for _, e := range ups {
			e.mu.Lock()
			n := 0
			for p, c := range e.hits {
				if strings.HasPrefix(p, "/address/"+addr+"/") {
					n += c
				}
			}
			e.mu.Unlock()
			out = append(out, n)
		}
		return out
	}
	cursor := strings.Repeat("cd", 32)
	for range 10 {
		get(t, h, "/btc/rest/address/bc1qsticky/txs")
		get(t, h, "/btc/rest/address/bc1qsticky/txs/chain/"+cursor)
	}
	nonZero := 0
	for _, n := range served("bc1qsticky") {
		if n > 0 {
			nonZero++
		}
	}
	if nonZero != 1 {
		t.Fatalf("pages of one address spread over upstreams: %v", served("bc1qsticky"))
	}
	// Different addresses still spread across upstreams.
	used := map[int]bool{}
	for i := range 60 {
		addr := fmt.Sprintf("bc1qaddr%d", i)
		get(t, h, "/btc/rest/address/"+addr+"/txs")
		for j, n := range served(addr) {
			if n > 0 {
				used[j] = true
			}
		}
	}
	if len(used) < 3 {
		t.Fatalf("addresses not spread: only upstreams %v used", used)
	}
}

func TestRESTRouteLearning(t *testing.T) {
	h64 := strings.Repeat("ef", 32)
	// "partial" lacks the mempool route entirely; both know /tx/{id}.
	partial := newEsplora(t, func(w http.ResponseWriter, r *http.Request) bool {
		if strings.HasPrefix(r.URL.Path, "/tx/") && r.URL.Path == "/tx/"+h64 {
			_, _ = fmt.Fprint(w, `{"status":{"confirmed":false}}`)
			return true
		}
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return true
		}
		return false
	})
	full := newEsplora(t, func(w http.ResponseWriter, r *http.Request) bool {
		switch {
		case r.URL.Path == "/mempool/recent":
			_, _ = fmt.Fprint(w, `[]`)
		case r.URL.Path == "/tx/"+h64:
			_, _ = fmt.Fprint(w, `{"status":{"confirmed":false}}`)
		case r.Method == http.MethodDelete:
			_, _ = fmt.Fprint(w, `ok`)
		default:
			return false
		}
		return true
	})
	m := managerFromYAML(t, fmt.Sprintf(`
defaults: {health_interval: 1h}
chains:
  - name: btc
    kind: bitcoin
    upstreams: [{name: partial, url: %q, priority: 0}, {name: full, url: %q, priority: 1}]
`, partial.srv.URL, full.srv.URL))
	h := PublicHandler(m)

	// Missing route: the 404 is not final; full answers, partial learns.
	for range 5 {
		if rec := get(t, h, "/btc/rest/mempool/recent"); rec.Code != 200 {
			t.Fatalf("mempool/recent: %d", rec.Code)
		}
	}
	if n := partial.count("/mempool/recent"); n != 1 {
		t.Fatalf("partial asked %d times for a route it lacks", n)
	}
	s := m.FindUpstream("btc", "partial").Snapshot(time.Now())
	if s.State != "healthy" || len(s.Unsupported) != 1 || s.Unsupported[0] != upstream.RouteKey("/mempool/recent") {
		t.Fatalf("partial status: %+v", s)
	}

	// Known route, missing resource: partial has served /tx/:hash, so its
	// 404 for an unknown tx is the answer and full is not asked.
	get(t, h, "/btc/rest/tx/"+h64)
	unknown := strings.Repeat("00", 32)
	if rec := get(t, h, "/btc/rest/tx/"+unknown); rec.Code != 404 {
		t.Fatalf("unknown tx: %d", rec.Code)
	}
	if n := full.count("/tx/" + unknown); n != 0 {
		t.Fatalf("genuine 404 was retried on another upstream (%d)", n)
	}

	// 405 means the route is missing, immediately.
	rec := doMethod(t, h, http.MethodDelete, "/btc/rest/some/route")
	if rec != 200 {
		t.Fatalf("405 not retried elsewhere: %d", rec)
	}

	// Per-route metrics exist and are templated.
	_, b := adminGet(t, m, "/metrics")
	if !strings.Contains(b, `path="/tx/:hash"`) || strings.Contains(b, h64) {
		t.Fatal("REST metrics missing or not templated")
	}
}
