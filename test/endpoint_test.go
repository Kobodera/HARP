// Endpoint-behavior tests: dual-address backends where only one address
// is connected at a time (node-1's Ethernet .162 / WiFi .20 pair).
package test

import (
	"fmt"
	"testing"
	"time"

	"harp/test/fakebackend"
)

// TestEndpointStickiness covers the one-NIC-at-a-time model: with no
// history the configured order decides; after the first endpoint stops
// answering, the last-good endpoint takes over — and stays preferred even
// after the first endpoint revives, so traffic doesn't flap back to a
// possibly-dark configured-first address. The probe loop re-discovers the
// active NIC within one interval (probes walk the same ordered list).
func TestEndpointStickiness(t *testing.T) {
	a := fakebackend.New("a", testModel, 1, 5*time.Millisecond)
	defer a.Close()
	b := fakebackend.New("b", testModel, 1, 5*time.Millisecond)
	defer b.Close()
	cfg := fmt.Sprintf(`
defaults:
  connect_timeout: 2s
pools:
  - name: qwen-pool
    nodes:
      - name: dual
        model: "%s"
        base_urls: ["%s", "%s"]
        max_concurrency: 1
        weight: 175
`, testModel, a.BaseURL(), b.BaseURL())
	p := startProxy(t, cfg)

	// 1. No history yet: the configured order decides — a answers.
	post(t, p, "qwen-pool")
	if a.RequestCount() != 1 || b.RequestCount() != 0 {
		t.Fatalf("first request: a=%d b=%d, want a=1 b=0", a.RequestCount(), b.RequestCount())
	}

	// 2. a goes dark; the request fails over to b, which becomes
	//    last-good.
	a.Kill()
	resp, _ := post(t, p, "qwen-pool")
	if resp.StatusCode != 200 {
		t.Fatalf("failover request: status %d", resp.StatusCode)
	}
	resp.Body.Close()
	if a.RequestCount() != 1 || b.RequestCount() != 1 {
		t.Fatalf("failover request: a=%d b=%d, want a=1 b=1", a.RequestCount(), b.RequestCount())
	}

	// 3. a revives: stickiness keeps traffic on b (last-good) instead of
	//    flapping back to the configured-first address.
	a.Revive()
	post(t, p, "qwen-pool")
	if b.RequestCount() != 2 || a.RequestCount() != 1 {
		t.Fatalf("after revive: a=%d b=%d, want a=1 b=2 (last-good preferred)",
			a.RequestCount(), b.RequestCount())
	}
}
