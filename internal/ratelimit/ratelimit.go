// Package ratelimit provides a simple token bucket rate limiter.
package ratelimit

import (
	"net/http"
	"sync"
	"time"
)

// Limiter is a simple token bucket rate limiter.
type Limiter struct {
	mu          sync.Mutex
	buckets     map[string]*bucket
	rate        float64 // tokens per second
	burst       int     // max tokens (burst capacity)
	cleanupTick *time.Ticker
	cleanupDone chan struct{}
}

type bucket struct {
	tokens     float64
	lastRefill time.Time
}

// New creates a new rate limiter.
// rate: tokens per second (sustained rate)
// burst: maximum burst capacity
func New(rate float64, burst int) *Limiter {
	l := &Limiter{
		buckets:     make(map[string]*bucket),
		rate:        rate,
		burst:       burst,
		cleanupTick: time.NewTicker(5 * time.Minute),
		cleanupDone: make(chan struct{}),
	}

	// Start cleanup goroutine to remove stale buckets.
	go l.cleanup()

	return l
}

// cleanup removes buckets that haven't been used in a while.
func (l *Limiter) cleanup() {
	for {
		select {
		case <-l.cleanupTick.C:
			l.mu.Lock()
			now := time.Now()
			for key, b := range l.buckets {
				// Remove buckets idle for more than 10 minutes.
				if now.Sub(b.lastRefill) > 10*time.Minute {
					delete(l.buckets, key)
				}
			}
			l.mu.Unlock()
		case <-l.cleanupDone:
			l.cleanupTick.Stop()
			return
		}
	}
}

// Stop stops the cleanup goroutine.
func (l *Limiter) Stop() {
	close(l.cleanupDone)
}

// Allow reports whether the key is allowed to proceed.
func (l *Limiter) Allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	b, exists := l.buckets[key]

	if !exists {
		// New bucket starts full.
		l.buckets[key] = &bucket{
			tokens:     float64(l.burst - 1), // Use one token immediately
			lastRefill: now,
		}
		return true
	}

	// Refill tokens based on elapsed time.
	elapsed := now.Sub(b.lastRefill).Seconds()
	b.tokens += elapsed * l.rate
	if b.tokens > float64(l.burst) {
		b.tokens = float64(l.burst)
	}
	b.lastRefill = now

	// Check if we have a token available.
	if b.tokens >= 1 {
		b.tokens--
		return true
	}

	return false
}

// Middleware returns an HTTP middleware that rate limits by client IP.
func (l *Limiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Extract client IP (handle X-Forwarded-For for proxied requests).
		ip := r.Header.Get("X-Forwarded-For")
		if ip == "" {
			ip = r.RemoteAddr
		} else {
			// X-Forwarded-For can be a comma-separated list; take the first.
			// For simplicity, just use the whole header as the key.
		}

		if !l.Allow(ip) {
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}
