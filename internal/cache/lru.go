// Package cache is a byte-bounded LRU with per-entry expiry.
package cache

import (
	"container/list"
	"sync"
	"time"
)

// Entry is a cached response.
type Entry struct {
	Body        []byte
	Status      int
	ContentType string
	Expires     time.Time // zero: never expires (evicted only by LRU)
}

type item struct {
	key string
	e   Entry
}

// LRU is safe for concurrent use.
type LRU struct {
	mu       sync.Mutex
	maxBytes int64
	maxEntry int64
	size     int64
	ll       *list.List
	m        map[string]*list.Element
}

// New returns an LRU holding at most maxBytes, refusing entries larger
// than maxEntry bytes.
func New(maxBytes, maxEntry int64) *LRU {
	return &LRU{maxBytes: maxBytes, maxEntry: maxEntry, ll: list.New(), m: map[string]*list.Element{}}
}

func cost(key string, e Entry) int64 { return int64(len(key) + len(e.Body) + len(e.ContentType) + 64) }

// Get returns a live entry and marks it recently used.
func (c *LRU) Get(key string, now time.Time) (Entry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.m[key]
	if !ok {
		return Entry{}, false
	}
	it := el.Value.(*item) //nolint:forcetypeassert // only *item is stored
	if !it.e.Expires.IsZero() && !now.Before(it.e.Expires) {
		c.removeLocked(el)
		return Entry{}, false
	}
	c.ll.MoveToFront(el)
	return it.e, true
}

// Set stores e under key. Oversized entries are ignored.
func (c *LRU) Set(key string, e Entry) {
	n := cost(key, e)
	if n > c.maxEntry || n > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.m[key]; ok {
		c.removeLocked(el)
	}
	c.m[key] = c.ll.PushFront(&item{key, e})
	c.size += n
	for c.size > c.maxBytes {
		c.removeLocked(c.ll.Back())
	}
}

func (c *LRU) removeLocked(el *list.Element) {
	it := el.Value.(*item) //nolint:forcetypeassert // only *item is stored
	c.ll.Remove(el)
	delete(c.m, it.key)
	c.size -= cost(it.key, it.e)
}

// Flush drops every entry.
func (c *LRU) Flush() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ll.Init()
	c.m = map[string]*list.Element{}
	c.size = 0
}

// Stats returns the entry count and accounted bytes.
func (c *LRU) Stats() (int, int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len(), c.size
}
