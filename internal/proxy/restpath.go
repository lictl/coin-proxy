package proxy

import (
	"hash/fnv"
	"math"
	"regexp"
	"strings"
	"sync"
)

var (
	hex64Re  = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)
	digitsRe = regexp.MustCompile(`^[0-9]+$`)
)

// restTemplate reduces a REST path to its route, so metrics and route
// learning work per endpoint rather than per txid or address:
// /tx/{64 hex}/outspend/3 -> /tx/:hash/outspend/:n,
// /address/bc1q…/txs -> /address/:addr/txs.
func restTemplate(p string) string {
	segs := strings.Split(strings.Trim(p, "/"), "/")
	for i, s := range segs {
		switch {
		case s == "":
		case hex64Re.MatchString(s):
			segs[i] = ":hash"
		case digitsRe.MatchString(s):
			segs[i] = ":n"
		case i > 0 && segs[i-1] == "address":
			segs[i] = ":addr"
		case len(s) > 32:
			segs[i] = ":id"
		}
	}
	return "/" + strings.Join(segs, "/")
}

// pagingKey returns the address (or scripthash) a history/UTXO request is
// about, so its pages can stay on one upstream.
func pagingKey(p string) string {
	segs := strings.Split(strings.Trim(p, "/"), "/")
	if len(segs) >= 2 && (segs[0] == "address" || segs[0] == "scripthash") {
		return segs[0] + "/" + segs[1]
	}
	return ""
}

// rendezvous is weighted rendezvous hashing: each (key, upstream) pair
// gets a stable score, so a key keeps mapping to the same upstream while
// it is available and only moves when that upstream drops out.
func rendezvous(key, name string, weight float64) float64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(name))
	u := (float64(h.Sum64()>>11) + 0.5) / float64(1<<53) // uniform in (0,1)
	return -weight / math.Log(u)
}

// labelSet bounds metric label cardinality: only routes that worked at
// least once are labelled, up to a fixed number per chain.
type labelSet struct {
	mu   sync.Mutex
	seen map[string]bool
}

const maxRouteLabels = 200

func (l *labelSet) label(template string, ok bool) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seen[template] {
		return template
	}
	if ok && len(l.seen) < maxRouteLabels {
		if l.seen == nil {
			l.seen = map[string]bool{}
		}
		l.seen[template] = true
		return template
	}
	return "other"
}
