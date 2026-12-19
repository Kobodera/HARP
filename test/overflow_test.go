package test

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"harp/test/fakebackend"
)

// Speed-aware affinity overflow (2026-12-12): a conversation whose home
// backend is free but degraded (congested, or far below its single-user
// baseline) yields to a faster free node — and the conversation is remapped
// there so it commits to the fast connection. The feature is opt-in; with it
// off, affinity behaves exactly as before (stickiness wins over speed).

func overflowCfg(f1, f2 *fakebackend.Fake, enabled string) string {
	return fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  connect_timeout: 2s
  queue:
    mode: hold
    max_wait: 30s
    max_depth: 16
affinity:
  enabled: true
  ttl: 5m
  overflow_when_degraded:
    enabled: %s
    inflight_ratio: 0.5
pools:
  - name: qwen-pool
    nodes:
      - name: fast
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 200
      - name: slow
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 5
        weight: 100
`, enabled, testModel, f1.BaseURL(), testModel, f2.BaseURL())
}

// fireAndForget posts body in a goroutine; the request holds a backend slot
// for as long as the fake's delay keeps it busy. Failures surface through the
// RequestCount assertions, so errors are swallowed here deliberately.
func fireAndForget(p *proxy, body string) {
	go func() {
		resp, err := http.Post(p.srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
		if err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
}

// runOverflowScenario drives the shared timeline both tests need:
//
//	t=0     L occupies fast (300ms)
//	t=50ms  X (fingerprint F) lands on slow (fast full) → mapping F→slow
//	t=100ms slow slows to 2s; O1-O3 occupy 3 of slow's 5 slots
//	         (delay reset to 10ms right after, so later requests stay quick
//	         while the occupants keep their 2s sleeps)
//	t=310ms L finishes → fast idle
//	t=320ms X2 (same fingerprint F) fires — the decision point
//	t=2.5s  occupants finished → slow idle and uncongested
//	         X3 (same fingerprint F) fires — proves where F is mapped
func runOverflowScenario(t *testing.T, p *proxy, fast, slow *fakebackend.Fake) {
	t.Helper()

	// L occupies fast's single slot for 300ms.
	fireAndForget(p, chatBody("qwen-pool"))
	time.Sleep(50 * time.Millisecond)

	// X maps fingerprint F to slow (fast is full).
	resp, _ := postRaw(t, p, turnBody("qwen-pool"))
	if resp.StatusCode != 200 {
		t.Fatalf("X: status %d", resp.StatusCode)
	}
	if got := slow.RequestCount(); got != 1 {
		t.Fatalf("X: slow count %d, want 1", got)
	}

	// O1-O3 occupy 3 of slow's 5 slots for ~2s.
	slow.SetDelay(2 * time.Second)
	fireAndForget(p, chatBodyContent("qwen-pool", "occ1"))
	fireAndForget(p, chatBodyContent("qwen-pool", "occ2"))
	fireAndForget(p, chatBodyContent("qwen-pool", "occ3"))
	time.Sleep(150 * time.Millisecond)   // let them acquire slots and start sleeping
	slow.SetDelay(10 * time.Millisecond) // later requests quick; occupants keep 2s

	time.Sleep(170 * time.Millisecond) // L's 300ms elapses; fast idles

	// X2: the decision point. Same fingerprint as X.
	resp, _ = postRaw(t, p, turnBody("qwen-pool"))
	if resp.StatusCode != 200 {
		t.Fatalf("X2: status %d", resp.StatusCode)
	}

	// Wait for the occupants to finish so slow is idle and uncongested.
	time.Sleep(2 * time.Second)

	// X3: proves where F ended up mapped.
	resp, _ = postRaw(t, p, turnBody("qwen-pool"))
	if resp.StatusCode != 200 {
		t.Fatalf("X3: status %d", resp.StatusCode)
	}
}

// TestSpeedAwareOverflowYieldsAndRemaps: with the feature on, X2 must leave
// the congested home (slow at 3/5) for the idle faster node (fast), and the
// conversation must be remapped there — X3 (fired once slow is healthy again)
// proves the mapping moved by landing on fast.
func TestSpeedAwareOverflowYieldsAndRemaps(t *testing.T) {
	fast := fakebackend.New("fast", testModel, 1, 300*time.Millisecond)
	defer fast.Close()
	slow := fakebackend.New("slow", testModel, 5, 10*time.Millisecond)
	defer slow.Close()
	p := startProxy(t, overflowCfg(fast, slow, "true"))

	runOverflowScenario(t, p, fast, slow)

	// X2 yielded to fast (fast = L + X2); X3 hit the remapped fast.
	if got := fast.RequestCount(); got != 3 {
		t.Errorf("fast count %d, want 3 (L + X2 yield + X3 remap hit)", got)
	}
	// slow keeps exactly X + O1-O3 — no later request returned to it.
	if got := slow.RequestCount(); got != 4 {
		t.Errorf("slow count %d, want 4 (X + 3 occupants); a later request crawled back", got)
	}
}

// TestSpeedAwareOverflowDisabledKeepsAffinity: with the feature off (the
// default), the same congested-home scenario must NOT yield — X2 hits slow
// (stickiness wins), and X3 hits slow again. This guards the opt-in gate.
func TestSpeedAwareOverflowDisabledKeepsAffinity(t *testing.T) {
	fast := fakebackend.New("fast", testModel, 1, 300*time.Millisecond)
	defer fast.Close()
	slow := fakebackend.New("slow", testModel, 5, 10*time.Millisecond)
	defer slow.Close()
	p := startProxy(t, overflowCfg(fast, slow, "false"))

	runOverflowScenario(t, p, fast, slow)

	// fast only ever took L; X2 and X3 stayed on slow.
	if got := fast.RequestCount(); got != 1 {
		t.Errorf("fast count %d, want 1 (L only) — degraded yield fired with the feature off", got)
	}
	if got := slow.RequestCount(); got != 6 {
		t.Errorf("slow count %d, want 6 (X + 3 occupants + X2 + X3)", got)
	}
}
