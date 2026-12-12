package cache

import (
	"strings"
	"testing"
	"time"
)

func TestLRUEvictionAndExpiry(t *testing.T) {
	now := time.Now()
	c := New(1000, 400)
	c.Set("big", Entry{Body: []byte(strings.Repeat("x", 500))})
	if _, ok := c.Get("big", now); ok {
		t.Fatal("oversized entry stored")
	}
	for _, k := range []string{"a", "b", "c", "d"} {
		c.Set(k, Entry{Body: []byte(strings.Repeat("x", 200))})
	}
	// 4 x ~265 bytes > 1000: "a" (least recently used) is gone.
	if _, ok := c.Get("a", now); ok {
		t.Fatal("LRU did not evict oldest")
	}
	if _, ok := c.Get("d", now); !ok {
		t.Fatal("newest evicted")
	}
	c.Set("ttl", Entry{Body: []byte("v"), Expires: now.Add(time.Second)})
	if _, ok := c.Get("ttl", now); !ok {
		t.Fatal("live entry missing")
	}
	if _, ok := c.Get("ttl", now.Add(2*time.Second)); ok {
		t.Fatal("expired entry served")
	}
	c.Flush()
	if n, b := c.Stats(); n != 0 || b != 0 {
		t.Fatalf("flush left %d entries / %d bytes", n, b)
	}
}
