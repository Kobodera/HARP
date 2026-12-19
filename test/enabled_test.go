// Tests for the per-node `enabled` flag (config + runtime exclusion).
//
// `enabled: false` excludes a node from its pool entirely: it gets no
// backend instance, receives no routing, and is not probed. The flag
// defaults to on (a nil *bool), so configs that omit it are unaffected.
package test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"harp/internal/config"
	"harp/test/fakebackend"
)

// TestDisabledNodeLeavesPool: a node marked enabled:false receives no
// traffic even though it has the higher weight and would normally win.
func TestDisabledNodeLeavesPool(t *testing.T) {
	f1 := fakebackend.New("fast", testModel, 1, 0)
	defer f1.Close()
	f2 := fakebackend.New("bulk", testModel, 1, 0)
	defer f2.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: fast
        enabled: false
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
      - name: bulk
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 100
`, testModel, f1.BaseURL(), testModel, f2.BaseURL())
	p := startProxy(t, cfg)

	for i := 0; i < 3; i++ {
		resp, _ := post(t, p, "qwen-pool")
		if resp.StatusCode != 200 {
			t.Fatalf("request %d: status %d", i, resp.StatusCode)
		}
		if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/bulk" {
			t.Errorf("request %d routed to %q, want bulk (fast is disabled)", i, got)
		}
	}
	if f1.RequestCount() != 0 {
		t.Errorf("disabled node saw %d requests, want 0", f1.RequestCount())
	}
}

// TestDisabledOnlyNodeEmptiesPool: disabling the only node of a pool is a
// valid transient state (the admin plane's enable/disable toggle parks nodes
// during maintenance). The config loads; routing to the parked pool fails
// fast with pool_empty rather than queueing or crashing.
func TestDisabledOnlyNodeEmptiesPool(t *testing.T) {
	cfgText := `
pools:
  - name: p
    nodes:
      - name: only
        enabled: false
        model: m
        base_urls: ["http://h:1"]
        max_concurrency: 1
`
	path := filepath.Join(t.TempDir(), "c.yaml")
	if err := os.WriteFile(path, []byte(cfgText), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("all-disabled pool should be valid now, got %v", err)
	}
	if len(cfg.Pools) != 1 || len(cfg.Pools[0].Nodes) != 1 {
		t.Fatal("parked pool shape lost")
	}

	// End-to-end: the proxy serves the parked pool as pool_empty.
	p := startProxy(t, cfgText)
	resp, data := postRaw(t, p, chatBody("p"))
	if resp.StatusCode != 503 {
		t.Fatalf("parked pool request: code=%d, want 503 (body %s)", resp.StatusCode, data)
	}
	if code := errCode(t, data); code != "pool_empty" {
		t.Fatalf("error code = %q, want pool_empty", code)
	}
}

// TestEnabledFieldParsing: omitted → on, true → on, false → off.
func TestEnabledFieldParsing(t *testing.T) {
	cfgText := `
pools:
  - name: p
    nodes:
      - name: off
        enabled: false
        model: m
        base_urls: ["http://h:1"]
        max_concurrency: 1
      - name: on
        enabled: true
        model: m
        base_urls: ["http://h:2"]
        max_concurrency: 1
      - name: default
        model: m
        base_urls: ["http://h:3"]
        max_concurrency: 1
`
	path := filepath.Join(t.TempDir(), "c.yaml")
	if err := os.WriteFile(path, []byte(cfgText), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*config.Node{}
	for i := range cfg.Pools[0].Nodes {
		n := &cfg.Pools[0].Nodes[i]
		byName[n.Name] = n
	}
	if byName["off"].IsEnabled() {
		t.Error("enabled: false should be off")
	}
	if !byName["on"].IsEnabled() {
		t.Error("enabled: true should be on")
	}
	if !byName["default"].IsEnabled() {
		t.Error("omitted enabled should default to on")
	}
}
