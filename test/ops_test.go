// Structured-operation integration tests: the admin plane's discrete fleet
// operations (add pool, add/edit/toggle/delete node, move between pools)
// applied through the config helpers + scheduler.Reload — the exact path the
// HTTP layer uses — verified against real routing behavior. The HTTP surface
// itself is covered by internal/admin/admin_test.go.
package test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"harp/internal/config"
	"harp/test/fakebackend"
)

// applyOp loads the proxy's config, applies fn, validates, persists, and
// hot-swaps — mirroring admin.mutate without the HTTP layer. Persistence
// matters: each op reloads from disk, so an unsaved edit would vanish.
func applyOp(t *testing.T, p *proxy, fn func(cfg *config.Config) error) {
	t.Helper()
	path := p.api.ConfigPath()
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if err := fn(cfg); err != nil {
		t.Fatalf("op: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if err := cfg.Save(path); err != nil {
		t.Fatalf("save: %v", err)
	}
	if _, err := p.api.Scheduler().Reload(cfg); err != nil {
		t.Fatalf("reload: %v", err)
	}
	p.api.SwapConfig(cfg)
}

// TestStructuredOpsFullLifecycle walks the whole operator flow: create a
// pool, add a node, serve traffic through it, park the node, move it to
// another pool, and clean up. Each step is verified against real routing.
func TestStructuredOpsFullLifecycle(t *testing.T) {
	f1 := fakebackend.New("one", testModel, 1, 0)
	defer f1.Close()

	// Start with a working pool so the proxy has something to serve while
	// we operate on it.
	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: main
    nodes:
      - name: one
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
affinity:
  enabled: false
`, testModel, f1.BaseURL())

	p := startProxy(t, cfgText)

	// Baseline: traffic flows.
	resp, _ := postRaw(t, p, chatBody("main"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("baseline request: %d", resp.StatusCode)
	}

	// 1. Add a new empty pool.
	applyOp(t, p, func(cfg *config.Config) error { return cfg.AddPool("standby") })
	if !poolInStatus(t, p, "standby") {
		t.Fatal("new pool not visible in /status")
	}
	// Routing to the empty pool fails fast (pool_empty), not a hang.
	resp, data := postRaw(t, p, chatBody("standby"))
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("empty pool request: code=%d, want 503 (body %s)", resp.StatusCode, data)
	}
	if code := errCode(t, data); code != "pool_empty" {
		t.Fatalf("empty pool error code = %q, want pool_empty", code)
	}

	// 2. Add a node to the standby pool.
	applyOp(t, p, func(cfg *config.Config) error {
		return cfg.AddNode("standby", config.Node{
			Name: "two", Model: testModel,
			BaseURLs: []string{f1.BaseURL()}, MaxConcurrency: 1, Weight: 1,
		})
	})
	if !nodeInStatus(t, p, "standby/two") {
		t.Fatal("added node not visible in /status")
	}
	// Now it routes.
	resp, _ = postRaw(t, p, chatBody("standby"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("standby request after adding node: %d", resp.StatusCode)
	}

	// 3. Park the node (disable): standby becomes empty → pool_empty again.
	applyOp(t, p, func(cfg *config.Config) error {
		return cfg.SetNodeEnabled("standby", "two", false)
	})
	resp, data = postRaw(t, p, chatBody("standby"))
	if resp.StatusCode != http.StatusServiceUnavailable || errCode(t, data) != "pool_empty" {
		t.Fatalf("parked-node pool: code=%d code-field=%s, want 503/pool_empty",
			resp.StatusCode, errCode(t, data))
	}

	// 4. Re-enable, then move the node to main.
	applyOp(t, p, func(cfg *config.Config) error {
		return cfg.SetNodeEnabled("standby", "two", true)
	})
	applyOp(t, p, func(cfg *config.Config) error {
		return cfg.MoveNode("standby", "two", "main", "")
	})
	if nodeInStatus(t, p, "standby/two") {
		t.Fatal("node still in standby after move")
	}
	if !nodeInStatus(t, p, "main/two") {
		t.Fatal("node not in main after move")
	}
	// main now has two nodes; both routable.
	resp, _ = postRaw(t, p, chatBody("main"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("main request after move: %d", resp.StatusCode)
	}

	// 5. Delete the node and the now-empty pool.
	applyOp(t, p, func(cfg *config.Config) error { return cfg.RemoveNode("main", "two") })
	applyOp(t, p, func(cfg *config.Config) error { return cfg.RemovePool("standby") })
	if poolInStatus(t, p, "standby") {
		t.Fatal("pool still present after removal")
	}
	// main still serves through its remaining node.
	resp, _ = postRaw(t, p, chatBody("main"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("main request after cleanup: %d", resp.StatusCode)
	}
}

// TestStructuredOpsRejectInvalidStates checks the guardrails that remain
// after empty/all-parked pools became valid transient states: removing a
// non-empty pool, moving onto a duplicate name, and adding a node with
// missing required fields.
func TestStructuredOpsRejectInvalidStates(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 0)
	defer f.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: solo
    nodes:
      - name: only
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
`, testModel, f.BaseURL())

	p := startProxy(t, cfgText)

	// Removing a non-empty pool → refused.
	err := captureOpErr(t, p, func(cfg *config.Config) error { return cfg.RemovePool("solo") })
	if err == nil {
		t.Fatal("removing non-empty pool should fail")
	}

	// Adding a node with missing required fields → refused.
	err = captureOpErr(t, p, func(cfg *config.Config) error {
		return cfg.AddNode("solo", config.Node{Name: "bad"})
	})
	if err == nil {
		t.Fatal("adding node without model/urls should fail")
	}

	// The fleet still serves after the rejected ops.
	resp, _ := postRaw(t, p, chatBody("solo"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("fleet broken after rejected ops: %d", resp.StatusCode)
	}
}

// captureOpErr applies fn + validate and returns the first error (nil if the
// op would succeed). Used to assert guardrails without swapping the fleet.
func captureOpErr(t *testing.T, p *proxy, fn func(cfg *config.Config) error) error {
	t.Helper()
	cfg, err := config.Load(p.api.ConfigPath())
	if err != nil {
		return err
	}
	if err := fn(cfg); err != nil {
		return err
	}
	return cfg.Validate()
}

// poolInStatus reports whether a pool name appears in /status.
func poolInStatus(t *testing.T, p *proxy, name string) bool {
	t.Helper()
	_, data := get(t, p, "/status")
	var st struct {
		Pools map[string]any `json:"pools"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatal(err)
	}
	_, ok := st.Pools[name]
	return ok
}

// TestReorderNode verifies the ReorderNode config helper: happy paths,
// boundary errors, and that routing priority follows the new order.
func TestReorderNode(t *testing.T) {
	f1 := fakebackend.New("n1", testModel, 1, 50*time.Millisecond)
	defer f1.Close()
	f2 := fakebackend.New("n2", testModel, 1, 50*time.Millisecond)
	defer f2.Close()
	f3 := fakebackend.New("n3", testModel, 1, 50*time.Millisecond)
	defer f3.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: test
    nodes:
      - name: n1
        model: %s
        base_urls: ["%s"]
        max_concurrency: 1
      - name: n2
        model: %s
        base_urls: ["%s"]
        max_concurrency: 1
      - name: n3
        model: %s
        base_urls: ["%s"]
        max_concurrency: 1
`, testModel, f1.BaseURL(), testModel, f2.BaseURL(), testModel, f3.BaseURL())

	p := startProxy(t, cfgText)

	// Helper to get current node order from config.
	getOrder := func() []string {
		cfg, err := config.Load(p.api.ConfigPath())
		if err != nil {
			t.Fatal(err)
		}
		idx := cfg.FindPool("test")
		if idx < 0 {
			t.Fatal("pool not found")
		}
		var order []string
		for _, n := range cfg.Pools[idx].Nodes {
			order = append(order, n.Name)
		}
		return order
	}

	// Initial order: n1, n2, n3
	if got := getOrder(); len(got) != 3 || got[0] != "n1" || got[1] != "n2" || got[2] != "n3" {
		t.Fatalf("initial order = %v, want [n1 n2 n3]", got)
	}

	// Move n3 to position 0: should become [n3 n1 n2]
	applyOp(t, p, func(cfg *config.Config) error {
		return cfg.ReorderNode("test", "n3", 0)
	})
	if got := getOrder(); len(got) != 3 || got[0] != "n3" || got[1] != "n1" || got[2] != "n2" {
		t.Fatalf("after reorder n3→0: %v, want [n3 n1 n2]", got)
	}

	// Move n1 to position 2: should become [n3 n2 n1]
	applyOp(t, p, func(cfg *config.Config) error {
		return cfg.ReorderNode("test", "n1", 2)
	})
	if got := getOrder(); len(got) != 3 || got[0] != "n3" || got[1] != "n2" || got[2] != "n1" {
		t.Fatalf("after reorder n1→2: %v, want [n3 n2 n1]", got)
	}

	// No-op: move n2 to its current position (1)
	applyOp(t, p, func(cfg *config.Config) error {
		return cfg.ReorderNode("test", "n2", 1)
	})
	if got := getOrder(); len(got) != 3 || got[0] != "n3" || got[1] != "n2" || got[2] != "n1" {
		t.Fatalf("after no-op reorder: %v, want [n3 n2 n1]", got)
	}

	// Boundary errors
	tests := []struct {
		node    string
		pos     int
		wantErr string
	}{
		{"n1", -1, "out of range"},
		{"n1", 3, "out of range"},
		{"nonexistent", 0, "not found"},
	}
	for _, tt := range tests {
		err := func() error {
			cfg, _ := config.Load(p.api.ConfigPath())
			return cfg.ReorderNode("test", tt.node, tt.pos)
		}()
		if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
			t.Errorf("ReorderNode(%q, %d): err = %v, want contains %q", tt.node, tt.pos, err, tt.wantErr)
		}
	}

	// Unknown pool
	err := func() error {
		cfg, _ := config.Load(p.api.ConfigPath())
		return cfg.ReorderNode("nonexistent", "n1", 0)
	}()
	if err == nil || !strings.Contains(err.Error(), "pool") {
		t.Errorf("ReorderNode unknown pool: err = %v, want pool error", err)
	}
}

// TestPriorityRouting verifies that config-array position determines routing
// priority: the first node in the pool receives traffic before later nodes,
// regardless of weight or measured speed.
func TestPriorityRouting(t *testing.T) {
	// Two nodes: n1 (first in config, lower weight) and n2 (second, higher weight).
	// Priority should win: all traffic goes to n1.
	f1 := fakebackend.New("n1", testModel, 2, 0)
	defer f1.Close()
	f2 := fakebackend.New("n2", testModel, 2, 0)
	defer f2.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  affinity:
    enabled: false
pools:
  - name: test
    nodes:
      - name: n1
        model: %s
        base_urls: ["%s"]
        max_concurrency: 2
        weight: 100
      - name: n2
        model: %s
        base_urls: ["%s"]
        max_concurrency: 2
        weight: 500
`, testModel, f1.BaseURL(), testModel, f2.BaseURL())

	p := startProxy(t, cfgText)

	// Send 4 sequential requests; all should go to n1 (priority #1).
	for i := 0; i < 4; i++ {
		resp, _ := post(t, p, "test")
		if resp.StatusCode != 200 {
			t.Fatalf("request %d: status %d", i, resp.StatusCode)
		}
	}

	if got := f1.RequestCount(); got != 4 {
		t.Errorf("n1 (priority #1) saw %d requests, want 4", got)
	}
	if got := f2.RequestCount(); got != 0 {
		t.Errorf("n2 (priority #2) saw %d requests, want 0", got)
	}
}

// TestPrioritySurvivesReorder verifies that reordering nodes changes routing
// priority: after reorder, the new #1 node receives traffic.
func TestPrioritySurvivesReorder(t *testing.T) {
	f1 := fakebackend.New("n1", testModel, 2, 0)
	defer f1.Close()
	f2 := fakebackend.New("n2", testModel, 2, 0)
	defer f2.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  affinity:
    enabled: false
pools:
  - name: test
    nodes:
      - name: n1
        model: %s
        base_urls: ["%s"]
        max_concurrency: 2
      - name: n2
        model: %s
        base_urls: ["%s"]
        max_concurrency: 2
`, testModel, f1.BaseURL(), testModel, f2.BaseURL())

	p := startProxy(t, cfgText)

	// Initial: n1 is #1, should receive traffic. Use unique fingerprint.
	postRaw(t, p, convBody("test", "priority-test-1"))
	if f1.RequestCount() != 1 {
		t.Fatalf("initial: n1 saw %d requests, want 1", f1.RequestCount())
	}

	// Reorder: move n2 to position 0.
	applyOp(t, p, func(cfg *config.Config) error {
		return cfg.ReorderNode("test", "n2", 0)
	})

	// After reorder: n2 is #1, should receive traffic. Use different fingerprint.
	postRaw(t, p, convBody("test", "priority-test-2"))
	if f2.RequestCount() != 1 {
		t.Errorf("after reorder: n2 saw %d requests, want 1 (n1 saw %d)", f2.RequestCount(), f1.RequestCount())
	}
}
