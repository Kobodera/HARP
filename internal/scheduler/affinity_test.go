package scheduler

import (
	"testing"
	"time"
)

func TestAffinityCacheBasic(t *testing.T) {
	c := NewAffinityCache(true, time.Hour, 10)
	if _, ok := c.Get("nope"); ok {
		t.Fatal("empty cache should miss")
	}
	c.Set("k", "b1")
	if id, ok := c.Get("k"); !ok || id != "b1" {
		t.Fatalf("Get = %q, %v; want b1, true", id, ok)
	}
}

func TestAffinityCacheTTL(t *testing.T) {
	c := NewAffinityCache(true, 50*time.Millisecond, 10)
	c.Set("k", "b1")
	if _, ok := c.Get("k"); !ok {
		t.Fatal("expected hit before TTL")
	}
	time.Sleep(80 * time.Millisecond)
	if _, ok := c.Get("k"); ok {
		t.Fatal("expected miss after TTL expiry")
	}
}

func TestAffinityCacheEviction(t *testing.T) {
	c := NewAffinityCache(true, time.Hour, 2)
	c.Set("a", "b1")
	time.Sleep(3 * time.Millisecond)
	c.Set("b", "b2")
	time.Sleep(3 * time.Millisecond)
	c.Set("c", "b3") // evicts oldest ("a")

	if _, ok := c.Get("a"); ok {
		t.Error("'a' should have been evicted")
	}
	if _, ok := c.Get("b"); !ok {
		t.Error("'b' should still be present")
	}
	if _, ok := c.Get("c"); !ok {
		t.Error("'c' should still be present")
	}
	entries, _, _, _ := c.Stats()
	if entries != 2 {
		t.Errorf("entries = %d, want 2", entries)
	}
}

func TestAffinityCacheSetIfAbsent(t *testing.T) {
	c := NewAffinityCache(true, time.Hour, 10)
	c.Set("k", "b1")
	c.SetIfAbsent("k", "b2")
	if id, _ := c.Get("k"); id != "b1" {
		t.Errorf("SetIfAbsent overwrote existing entry: %q", id)
	}
	c.SetIfAbsent("k2", "b2")
	if id, _ := c.Get("k2"); id != "b2" {
		t.Errorf("SetIfAbsent new key = %q, want b2", id)
	}
}

func TestAffinityCacheCounters(t *testing.T) {
	c := NewAffinityCache(true, time.Hour, 10)
	c.Get("missing") // miss
	c.NoteHit()
	c.NoteOverflow()
	_, hits, misses, overflows := c.Stats()
	if hits != 1 || misses != 1 || overflows != 1 {
		t.Errorf("counters: hits=%d misses=%d overflows=%d; want 1/1/1", hits, misses, overflows)
	}
}
