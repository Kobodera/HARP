// Hot-reload tests (admin plane): config swaps must preserve live backend
// state for unchanged pool/node identities, reject invalid documents
// without touching the running fleet, and release queued waiters whose
// route changed. The admin HTTP layer itself is covered by
// internal/admin/admin_test.go; these exercise the scheduler semantics
// through the real proxy stack.
package test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"harp/internal/config"
	"harp/test/fakebackend"
)

// reloadTo writes newCfg to the proxy's config file and hot-swaps the
// scheduler, exactly as the admin plane does.
func reloadTo(t *testing.T, p *proxy, newCfg string) {
	t.Helper()
	path := p.api.ConfigPath()
	if path == "" {
		t.Fatal("proxy has no config path recorded")
	}
	if err := os.WriteFile(path, []byte(newCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("reload config invalid: %v", err)
	}
	if _, err := p.api.Scheduler().Reload(cfg); err != nil {
		t.Fatalf("reload: %v", err)
	}
	p.api.SwapConfig(cfg)
}

// TestReloadPreservesStateForUnchangedNode: an open circuit and recorded
// request history survive a reload that leaves the node untouched. The
// whole point of state transfer — a fleet edit must not forgive a dead node.
func TestReloadPreservesStateForUnchangedNode(t *testing.T) {
	dead := fakebackend.New("dead", testModel, 1, 0)
	dead.Close() // nothing listens: requests to it fail at dial
	alive := fakebackend.New("alive", testModel, 1, 0)
	defer alive.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  connect_timeout: 300ms
pools:
  - name: qwen-pool
    nodes:
      - name: dead
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
      - name: alive
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
`, testModel, dead.BaseURL(), testModel, alive.BaseURL())

	p := startProxy(t, cfgText)

	// Drive the dead node's circuit open via real request failures.
	for i := 0; i < 4; i++ {
		postRaw(t, p, chatBody("qwen-pool"))
	}
	waitState(t, p, "qwen-pool/dead", "down", 3*time.Second)

	// Reload with an identical fleet definition (only a comment-level
	// change would do; we re-emit the same nodes).
	reloadTo(t, p, cfgText)

	// The dead node must still be parked — reload did not forgive it.
	if s, _ := backendState(t, p, "qwen-pool/dead"); s != "down" {
		t.Fatalf("dead node state after reload = %q, want down (state must survive)", s)
	}
	// And traffic still flows through the alive node.
	resp, data := postRaw(t, p, chatBody("qwen-pool"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("post-reload request: %d (%s)", resp.StatusCode, data)
	}
	if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/alive" {
		t.Fatalf("backend = %q, want qwen-pool/alive", got)
	}
}

// TestReloadRebuildsChangedNode: changing a node's routing-relevant fields
// (here: the endpoint) rebuilds that backend — fresh circuit, fresh history.
func TestReloadRebuildsChangedNode(t *testing.T) {
	f1 := fakebackend.New("one", testModel, 1, 0)
	defer f1.Close()

	base := fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  connect_timeout: 300ms
pools:
  - name: qwen-pool
    nodes:
      - name: one
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
`, testModel, f1.BaseURL())

	p := startProxy(t, base)
	postRaw(t, p, chatBody("qwen-pool")) // warm request history

	// Point the node at a dead address: routing-relevant change → rebuild.
	changed := strings.Replace(base, f1.BaseURL(), "http://127.0.0.1:1", 1)
	reloadTo(t, p, changed)

	// The rebuilt backend starts clean: no open circuit carried over.
	if s, _ := backendState(t, p, "qwen-pool/one"); s != "up" {
		t.Fatalf("rebuilt node state = %q, want up (rebuild resets circuit)", s)
	}
	// Traffic to the changed node now fails (dead address) — expected.
	resp, _ := postRaw(t, p, chatBody("qwen-pool"))
	if resp.StatusCode == http.StatusOK {
		t.Fatal("request succeeded against dead endpoint after reload")
	}
}

// TestReloadAddsAndRemovesNodes: a reload that adds a node makes it
// routable immediately; removing one takes it out of rotation at once.
func TestReloadAddsAndRemovesNodes(t *testing.T) {
	f1 := fakebackend.New("one", testModel, 1, 0)
	f2 := fakebackend.New("two", testModel, 1, 0)
	defer f1.Close()
	defer f2.Close()

	oneOnly := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: qwen-pool
    nodes:
      - name: one
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
affinity:
  enabled: false
`, testModel, f1.BaseURL())

	p := startProxy(t, oneOnly)

	// Add node two (explicit document — no string surgery). Affinity stays
	// off so repeated identical requests spread across candidates.
	withTwo := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: qwen-pool
    nodes:
      - name: one
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
      - name: two
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
affinity:
  enabled: false
`, testModel, f1.BaseURL(), testModel, f2.BaseURL())
	reloadTo(t, p, withTwo)

	// Both nodes are now in the fleet. The scheduler picks by least-inflight
	// per weight with config-order tie-break, so identical zero-inflight
	// requests all land on the first node — that is correct behavior, not a
	// reload bug. Verify membership via /status instead of traffic spread.
	if !nodeInStatus(t, p, "qwen-pool/two") {
		t.Fatal("added node qwen-pool/two not in /status after reload")
	}
	resp, _ := postRaw(t, p, chatBody("qwen-pool"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("request after adding node: %d", resp.StatusCode)
	}

	// Remove node two again.
	reloadTo(t, p, oneOnly)
	if nodeInStatus(t, p, "qwen-pool/two") {
		t.Fatal("removed node still present in /status")
	}
	for i := 0; i < 4; i++ {
		resp, _ := postRaw(t, p, chatBody("qwen-pool"))
		if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/one" {
			t.Fatalf("after removal: backend = %q, want qwen-pool/one only", got)
		}
	}
}

// nodeInStatus reports whether a pool/node id appears in /status without
// failing the test when it is absent (backendState fatals on missing).
func nodeInStatus(t *testing.T, p *proxy, id string) bool {
	t.Helper()
	_, data := get(t, p, "/status")
	var st struct {
		Pools map[string]struct {
			Nodes []map[string]any `json:"nodes"`
		} `json:"pools"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatal(err)
	}
	for _, pool := range st.Pools {
		for _, n := range pool.Nodes {
			if nid, _ := n["id"].(string); nid == id {
				return true
			}
		}
	}
	return false
}

// TestReloadRejectsInvalidConfig: an invalid document must leave the
// running fleet completely untouched.
func TestReloadRejectsInvalidConfig(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 0)
	defer f.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: qwen-pool
    nodes:
      - name: only
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
`, testModel, f.BaseURL())

	p := startProxy(t, cfgText)
	postRaw(t, p, chatBody("qwen-pool")) // prove the fleet works first

	// Invalid: duplicate pool name.
	bad := cfgText + `
  - name: qwen-pool
    nodes:
      - name: x
        model: m
        base_urls: ["http://127.0.0.1:9"]
        max_concurrency: 1
`
	path := p.api.ConfigPath()
	if err := os.WriteFile(path, []byte(bad), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := config.Load(path); err == nil {
		t.Fatal("expected invalid config to fail validation")
	}
	// The scheduler was never asked to reload (admin plane would have
	// refused before calling Reload), and the fleet still serves.
	resp, data := postRaw(t, p, chatBody("qwen-pool"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("fleet broken after rejected reload: %d (%s)", resp.StatusCode, data)
	}
}

// TestReloadExpiresWaitersOnChangedRoute: a queued request whose candidate
// set disappears is released with a retryable fleet_reloaded error instead
// of hanging until its queue timeout.
func TestReloadExpiresWaitersOnChangedRoute(t *testing.T) {
	f1 := fakebackend.New("one", testModel, 1, 300*time.Millisecond)
	defer f1.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: qwen-pool
    nodes:
      - name: one
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
defaults:
  queue:
    mode: hold
    max_wait: 30s
affinity:
  enabled: false
`, testModel, f1.BaseURL())

	p := startProxy(t, cfgText)

	// Saturate the single slot, then queue a second request.
	busy := make(chan struct{})
	go func() {
		postRaw(t, p, chatBody("qwen-pool"))
		close(busy)
	}()
	time.Sleep(80 * time.Millisecond) // let the first request take the slot

	errCh := make(chan []byte, 1)
	go func() {
		_, data := postRaw(t, p, chatBody("qwen-pool"))
		errCh <- data
	}()
	time.Sleep(120 * time.Millisecond) // ensure the second request is queued

	// Reload removing the node: the waiter's route is gone.
	reloadTo(t, p, `
listen: "127.0.0.1:0"
pools:
  - name: other-pool
    nodes:
      - name: elsewhere
        model: "`+testModel+`"
        base_urls: ["http://127.0.0.1:9"]
        max_concurrency: 1
`)

	select {
	case data := <-errCh:
		if code := errCode(t, data); code != "fleet_reloaded" {
			t.Fatalf("queued request error code = %q, want fleet_reloaded (body: %s)", code, data)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued waiter was not released by reload (still hanging)")
	}
	<-busy // let the in-flight request finish
}

// TestReloadKeepsLiveRequestsOnOldBackend: a lease granted before the swap
// finishes on its original backend; reload does not yank it mid-request.
func TestReloadKeepsLiveRequestsOnOldBackend(t *testing.T) {
	f1 := fakebackend.New("one", testModel, 1, 400*time.Millisecond)
	defer f1.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: qwen-pool
    nodes:
      - name: one
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
affinity:
  enabled: false
`, testModel, f1.BaseURL())

	p := startProxy(t, cfgText)

	type result struct {
		code    int
		backend string
	}
	resCh := make(chan result, 1)
	go func() {
		resp, _ := postRaw(t, p, chatBody("qwen-pool"))
		resCh <- result{resp.StatusCode, resp.Header.Get("X-Harp-Backend")}
	}()
	time.Sleep(100 * time.Millisecond) // request is mid-flight on f1

	// Swap the fleet out from under it.
	reloadTo(t, p, `
listen: "127.0.0.1:0"
pools:
  - name: qwen-pool
    nodes:
      - name: one
        model: "`+testModel+`"
        base_urls: ["http://127.0.0.1:9"]
        max_concurrency: 1
`)

	res := <-resCh
	if res.code != http.StatusOK {
		t.Fatalf("in-flight request after reload: code %d, want 200 (lease must finish)", res.code)
	}
	if res.backend != "qwen-pool/one" {
		t.Fatalf("in-flight request backend = %q, want qwen-pool/one", res.backend)
	}
	if f1.RequestCount() != 1 {
		t.Fatalf("fake saw %d requests, want exactly 1 (no retry after reload)", f1.RequestCount())
	}
}

// TestReloadNoOverAdmissionUnderDeepQueue: a reload that leaves the pool
// unchanged must not let the backend exceed max_concurrency while queued
// waiters exist. The replacement adopts the outgoing slot channel, so old
// in-flight leases and new acquisitions count against one capacity; the
// fake's overserved tripwire and MaxConcurrency record catch violations.
func TestReloadNoOverAdmissionUnderDeepQueue(t *testing.T) {
	f := fakebackend.New("one", testModel, 1, 300*time.Millisecond)
	defer f.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: qwen-pool
    nodes:
      - name: one
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
affinity:
  enabled: false
`, testModel, f.BaseURL())

	p := startProxy(t, cfgText)

	// Saturate: one request in flight, the rest queued (hold mode, depth 64).
	const n = 6
	var wg sync.WaitGroup
	codes := make(chan int, n+8) // room for the post-reload arrivals too
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, _ := postRaw(t, p, chatBody("qwen-pool"))
			codes <- resp.StatusCode
		}()
	}
	time.Sleep(120 * time.Millisecond) // 1 in flight, 5 queued

	// Reload with an identical fleet: reuse path — the new generation must
	// adopt the outgoing semaphore instead of opening a second one.
	reloadTo(t, p, cfgText)

	// NEW arrivals after the reload route to the new generation while the
	// old generation still holds its in-flight lease. Without semaphore
	// adoption these two instances each grant a slot → 2 concurrent at the
	// fake (the over-admission the fix prevents).
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, _ := postRaw(t, p, chatBody("qwen-pool"))
			codes <- resp.StatusCode
		}()
	}

	wg.Wait()
	close(codes)
	for c := range codes {
		if c != http.StatusOK {
			t.Fatalf("request after reload: %d, want 200", c)
		}
	}
	if f.Overserved() != 0 {
		t.Fatalf("backend saw %d over-subscribed requests (max_concurrency exceeded after reload)", f.Overserved())
	}
	if mc := f.MaxConcurrency(); mc > 1 {
		t.Fatalf("backend observed %d concurrent requests, want <= 1", mc)
	}
}

// TestReloadPreservesDecodeTPS: the rolling decode estimate is part of the
// preserved state — a warm node keeps its measured speed across a reload.
func TestReloadPreservesDecodeTPS(t *testing.T) {
	f := fakebackend.New("one", testModel, 1, 0)
	defer f.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: qwen-pool
    nodes:
      - name: one
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
`, testModel, f.BaseURL())

	p := startProxy(t, cfgText)
	postRaw(t, p, chatBody("qwen-pool")) // generates a decode sample

	_, before := backendState(t, p, "qwen-pool/one")
	tpsBefore, _ := before["avg_decode_tps"].(float64)

	reloadTo(t, p, cfgText)

	_, after := backendState(t, p, "qwen-pool/one")
	tpsAfter, _ := after["avg_decode_tps"].(float64)
	if tpsBefore <= 0 {
		t.Skip("no decode sample recorded (timing); cannot verify preservation")
	}
	if tpsAfter != tpsBefore {
		t.Fatalf("decode tps after reload = %v, want %v (EMA must survive)", tpsAfter, tpsBefore)
	}
}

// TestConfigSaveRoundTrip: Save emits a document that Load accepts, with
// the fleet semantics intact (endpoints normalized, effort/enabled kept).
func TestConfigSaveRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/harp.yaml"
	original := `
listen: "0.0.0.0:8787"
pools:
  - name: qwen
    nodes:
      - name: node-2
        model: qwen4-35b-a3b
        base_urls: ["http://192.0.2.40:8080"]
        max_concurrency: 1
        weight: 175
      - name: node-3
        model: qwen4-35b-a3b
        base_urls: ["http://192.0.2.36:8080/v1"]
        max_concurrency: 5
        weight: 100
        effort: medium
        enabled: false
        compat:
          maxTokensField: max_tokens
          supportsDeveloperRole: false
affinity:
  overflow_when_degraded:
    enabled: true
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.Save(path); err != nil {
		t.Fatalf("save: %v", err)
	}

	// A backup of the pre-save file must exist.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var hasBackup bool
	for _, e := range entries {
		if strings.Contains(e.Name(), ".bak-") {
			hasBackup = true
		}
	}
	if !hasBackup {
		t.Fatal("no timestamped backup written next to the config")
	}

	// The saved document reloads with identical semantics.
	cfg2, err := config.Load(path)
	if err != nil {
		t.Fatalf("saved config does not reload: %v", err)
	}
	if len(cfg2.Pools) != 1 || len(cfg2.Pools[0].Nodes) != 2 {
		t.Fatalf("round-trip lost fleet shape: %+v", cfg2.Pools)
	}
	n0, n1 := cfg2.Pools[0].Nodes[0], cfg2.Pools[0].Nodes[1]
	if got := n0.Endpoints(); len(got) != 1 || got[0] != "http://192.0.2.40:8080/v1" {
		t.Fatalf("node endpoints after round-trip = %v", got)
	}
	if n1.Effort != "medium" || n1.IsEnabled() {
		t.Fatalf("effort/enabled lost in round-trip: effort=%q enabled=%v", n1.Effort, n1.IsEnabled())
	}
	if !cfg2.OverflowDegradedEnabled() {
		t.Fatal("overflow_when_degraded.enabled lost in round-trip")
	}
}

// TestAffinityPreservedAcrossReload verifies that affinity entries for
// backends that survive a reload are preserved (not wiped), so ongoing
// conversations keep their sticky mapping.
func TestAffinityPreservedAcrossReload(t *testing.T) {
	f1 := fakebackend.New("n1", testModel, 2, 0)
	defer f1.Close()
	f2 := fakebackend.New("n2", testModel, 2, 0)
	defer f2.Close()

	cfgText := fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  affinity:
    enabled: true
    ttl: 1h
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

	// First request: establishes affinity to n1 (priority #1).
	body1 := convBody("test", "conv-affinity-test-1")
	resp1, _ := postRaw(t, p, body1)
	if resp1.StatusCode != 200 {
		t.Fatalf("first request: status %d", resp1.StatusCode)
	}
	backend1 := resp1.Header.Get("X-Harp-Backend")
	if backend1 != "test/n1" {
		t.Fatalf("first request routed to %q, want test/n1", backend1)
	}

	// Reload with identical config (n1 and n2 both survive).
	reloadTo(t, p, cfgText)

	// Second request with same conversation fingerprint: should still hit n1
	// (affinity preserved across reload).
	body2 := convBody("test", "conv-affinity-test-1") // same fingerprint
	resp2, _ := postRaw(t, p, body2)
	if resp2.StatusCode != 200 {
		t.Fatalf("second request: status %d", resp2.StatusCode)
	}
	backend2 := resp2.Header.Get("X-Harp-Backend")
	if backend2 != backend1 {
		t.Errorf("after reload: routed to %q, want %q (affinity should persist)", backend2, backend1)
	}

	// Check /status affinity stats.
	_, data := get(t, p, "/status")
	var st struct {
		Affinity struct {
			Entries int   `json:"entries"`
			Hits    int64 `json:"hits"`
		} `json:"affinity"`
	}
	json.Unmarshal(data, &st)
	if st.Affinity.Entries < 1 {
		t.Errorf("affinity entries = %d, want >= 1", st.Affinity.Entries)
	}
}

// TestAffinityPrunedForRetiredBackend verifies that affinity entries pointing
// to a removed backend are pruned on reload, and the conversation re-maps.
func TestAffinityPrunedForRetiredBackend(t *testing.T) {
	f1 := fakebackend.New("n1", testModel, 2, 0)
	defer f1.Close()
	f2 := fakebackend.New("n2", testModel, 2, 0)
	defer f2.Close()

	initialCfg := fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  affinity:
    enabled: true
    ttl: 1h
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

	p := startProxy(t, initialCfg)

	// First request: establishes affinity to n1.
	body1 := convBody("test", "conv-prune-test")
	resp1, _ := postRaw(t, p, body1)
	if resp1.Header.Get("X-Harp-Backend") != "test/n1" {
		t.Fatalf("initial route = %q, want test/n1", resp1.Header.Get("X-Harp-Backend"))
	}

	// Reload removing n1 (only n2 remains).
	reducedCfg := fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  affinity:
    enabled: true
    ttl: 1h
pools:
  - name: test
    nodes:
      - name: n2
        model: %s
        base_urls: ["%s"]
        max_concurrency: 2
`, testModel, f2.BaseURL())
	reloadTo(t, p, reducedCfg)

	// Second request with same fingerprint: n1 is gone, should re-map to n2.
	body2 := convBody("test", "conv-prune-test")
	resp2, _ := postRaw(t, p, body2)
	if resp2.StatusCode != 200 {
		t.Fatalf("after prune: status %d", resp2.StatusCode)
	}
	if backend := resp2.Header.Get("X-Harp-Backend"); backend != "test/n2" {
		t.Errorf("after prune: routed to %q, want test/n2 (old entry should be pruned)", backend)
	}
}

// convBody is a helper to build a chat completion request body with a specific
// conversation fingerprint (via unique first-user-message content).
func convBody(pool, fingerprint string) string {
	return fmt.Sprintf(`{"model":"%s","messages":[{"role":"user","content":"%s"}],"max_tokens":5}`, pool, fingerprint)
}
