package scheduler

import (
	"sync"
	"time"
)

// AffinityCache maps conversation fingerprints to the backend that should
// serve them, so multi-turn conversations keep hitting one node's prompt
// cache (DESIGN §6.3). Entries expire after TTL idle time; when full, the
// least-recently-used entry is evicted. All operations are safe for
// concurrent use.
type AffinityCache struct {
	mu         sync.Mutex
	enabled    bool
	ttl        time.Duration
	maxEntries int
	entries    map[string]*affEntry

	hits      int64
	misses    int64
	overflows int64
}

type affEntry struct {
	backendID string
	last      time.Time
}

// NewAffinityCache builds the cache; ttl <= 0 defaults to 2h and
// maxEntries <= 0 to 4096.
func NewAffinityCache(enabled bool, ttl time.Duration, maxEntries int) *AffinityCache {
	if ttl <= 0 {
		ttl = 2 * time.Hour
	}
	if maxEntries <= 0 {
		maxEntries = 4096
	}
	return &AffinityCache{
		enabled:    enabled,
		ttl:        ttl,
		maxEntries: maxEntries,
		entries:    map[string]*affEntry{},
	}
}

// Enabled reports whether stickiness is on. Thread-safe.
func (c *AffinityCache) Enabled() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.enabled
}

// Get returns the remembered backend for key, refreshing its freshness.
// Expired or absent entries count as a miss.
func (c *AffinityCache) Get(key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		c.misses++
		return "", false
	}
	if time.Since(e.last) > c.ttl {
		delete(c.entries, key)
		c.misses++
		return "", false
	}
	e.last = time.Now()
	return e.backendID, true
}

// Set records (or refreshes) the home backend for key.
func (c *AffinityCache) Set(key, backendID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setLocked(key, backendID)
}

// SetIfAbsent records key only when no live entry exists yet — a new
// conversation gets a home; an overflowing one keeps its original.
func (c *AffinityCache) SetIfAbsent(key, backendID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok && time.Since(e.last) <= c.ttl {
		return
	}
	c.setLocked(key, backendID)
}

func (c *AffinityCache) setLocked(key, backendID string) {
	if _, exists := c.entries[key]; !exists && len(c.entries) >= c.maxEntries {
		c.evictOldestLocked()
	}
	c.entries[key] = &affEntry{backendID: backendID, last: time.Now()}
}

func (c *AffinityCache) evictOldestLocked() {
	var oldestKey string
	var oldestTime time.Time
	first := true
	for k, e := range c.entries {
		if first || e.last.Before(oldestTime) {
			oldestKey, oldestTime, first = k, e.last, false
		}
	}
	if oldestKey != "" {
		delete(c.entries, oldestKey)
	}
}

// NoteHit records an affinity-routed request.
func (c *AffinityCache) NoteHit() {
	c.mu.Lock()
	c.hits++
	c.mu.Unlock()
}

// NoteOverflow records a request whose remembered backend was unavailable.
func (c *AffinityCache) NoteOverflow() {
	c.mu.Lock()
	c.overflows++
	c.mu.Unlock()
}

// Stats returns entry count and hit/miss/overflow counters.
func (c *AffinityCache) Stats() (entries int, hits, misses, overflows int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries), c.hits, c.misses, c.overflows
}

// RetainFor drops entries whose backendID is not in the given set, preserving
// stickiness for conversations routed to backends that survived a reload.
// Counters (hits/misses/overflows) are preserved across the prune.
func (c *AffinityCache) RetainFor(validIDs map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, e := range c.entries {
		if !validIDs[e.backendID] {
			delete(c.entries, k)
		}
	}
}
