// M2 end-to-end tests: circuit breaker, active probes, failover, and
// per-backend compat translation (DESIGN §7.2/§7.5/§8).
package test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"harp/test/fakebackend"
)

// deadPort refuses connections instantly — a stand-in for a killed backend
// without dial-timeout waits.
const deadPort = "http://127.0.0.1:1/v1"

// backendState returns a backend's /status row.
func backendState(t *testing.T, p *proxy, id string) (string, map[string]any) {
	t.Helper()
	_, data := get(t, p, "/status")
	var st struct {
		Backends []map[string]any `json:"backends"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatal(err)
	}
	for _, b := range st.Backends {
		if b["id"] == id {
			s, _ := b["state"].(string)
			return s, b
		}
	}
	t.Fatalf("backend %q not in /status", id)
	return "", nil
}

// waitState polls /status until the backend reaches want.
func waitState(t *testing.T, p *proxy, id, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if s, _ := backendState(t, p, id); s == want {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	s, _ := backendState(t, p, id)
	t.Fatalf("backend %q: state %q, want %q within %s", id, s, want, timeout)
}

// errCode extracts the OpenAI-style error code from a proxy error body.
func errCode(t *testing.T, data []byte) string {
	t.Helper()
	var eb struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(data, &eb); err != nil {
		t.Fatalf("error body not JSON: %s", data)
	}
	return eb.Error.Code
}

// TestProbeOpensCircuitWithoutTraffic: a dead backend is parked by active
// probes alone — no client request ever touches it.
func TestProbeOpensCircuitWithoutTraffic(t *testing.T) {
	f := fakebackend.New("alive", testModel, 1, 0)
	defer f.Close()
	cfg := fmt.Sprintf(`
defaults:
  health:
    interval: 100ms
    timeout: 1s
    probe_threshold: 2
    cooldown: 300ms
pools:
  - name: qwen-pool
    nodes:
      - name: dead
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
      - name: alive
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
`, testModel, deadPort, testModel, f.BaseURL())
	p := startProxy(t, cfg)
	p.startProbes()

	waitState(t, p, "qwen-pool/dead", "down", 5*time.Second)
	if s, _ := backendState(t, p, "qwen-pool/alive"); s != "up" {
		t.Errorf("alive state = %q, want up", s)
	}
	if f.RequestCount() != 0 {
		t.Errorf("alive backend saw %d requests, want 0 (no traffic in this test)", f.RequestCount())
	}
	// Probe evidence is recorded for /status.
	_, row := backendState(t, p, "qwen-pool/dead")
	if row["last_probe"] == nil || row["last_probe"] == "" {
		t.Error("no last_probe recorded on dead backend")
	}
}

// TestPoolAllOpenCircuit503: when every backend on a route is parked,
// requests fail fast with 503 circuit_open (not 429).
func TestPoolAllOpenCircuit503(t *testing.T) {
	cfg := fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: dead1
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
      - name: dead2
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
`, testModel, deadPort, testModel, deadPort)
	p := startProxy(t, cfg)

	// Three rounds: each request exhausts both backends (2 attempts),
	// tripping both breakers. All three answer 502.
	for i := 1; i <= 3; i++ {
		resp, data := post(t, p, "qwen-pool")
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("round %d: status %d (%s), want 502", i, resp.StatusCode, data)
		}
	}
	waitState(t, p, "qwen-pool/dead1", "down", 2*time.Second)
	waitState(t, p, "qwen-pool/dead2", "down", 2*time.Second)

	// Round 4: no routable backend → 503 circuit_open, immediately.
	start := time.Now()
	resp, data := post(t, p, "qwen-pool")
	elapsed := time.Since(start)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d (%s), want 503", resp.StatusCode, data)
	}
	if code := errCode(t, data); code != "circuit_open" {
		t.Errorf("error code = %q, want circuit_open", code)
	}
	if elapsed > 2*time.Second {
		t.Errorf("503 took %s — should be immediate, not a queue timeout", elapsed)
	}
}

// TestSingleNodePoolCircuitOpenFast: a one-node pool (a former "special" is
// now just a pool with one node) whose only backend is parked surfaces
// 502 circuit_open immediately — no dial timeout, no failover.
func TestSingleNodePoolCircuitOpenFast(t *testing.T) {
	f := fakebackend.New("alive", testModel, 1, 0)
	defer f.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: dead-pin
    nodes:
      - name: dead
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
  - name: qwen-pool
    nodes:
      - name: alive
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
`, testModel, deadPort, testModel, f.BaseURL())
	p := startProxy(t, cfg)

	// Three requests trip the passive breaker on the single-node pool.
	for i := 1; i <= 3; i++ {
		resp, _ := post(t, p, "dead-pin")
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("request %d: status %d, want 502 backend_unavailable", i, resp.StatusCode)
		}
	}
	waitState(t, p, "dead-pin/dead", "down", 2*time.Second)

	// The fourth: immediate 502 circuit_open, and alive is never touched.
	start := time.Now()
	resp, data := post(t, p, "dead-pin")
	elapsed := time.Since(start)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", resp.StatusCode)
	}
	if code := errCode(t, data); code != "circuit_open" {
		t.Errorf("error code = %q, want circuit_open", code)
	}
	if elapsed > time.Second {
		t.Errorf("single-node pool circuit-open took %s, want immediate", elapsed)
	}
	if f.RequestCount() != 0 {
		t.Errorf("alive backend saw %d requests; a single-node pool must never fail over", f.RequestCount())
	}
}

// TestFailoverOnDialError: a pooled request survives a dead first-choice
// backend and is served by the healthy one.
func TestFailoverOnDialError(t *testing.T) {
	f := fakebackend.New("alive", testModel, 1, 0)
	defer f.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: dead
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
      - name: alive
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 100
`, testModel, deadPort, testModel, f.BaseURL())
	p := startProxy(t, cfg)

	resp, data := post(t, p, "qwen-pool")
	if resp.StatusCode != 200 {
		t.Fatalf("status %d (%s), want 200 via failover", resp.StatusCode, data)
	}
	if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/alive" {
		t.Errorf("served by %q, want alive", got)
	}
	if !strings.Contains(string(data), "pong from alive") {
		t.Errorf("body %s, want pong from alive", data)
	}
}

// TestFailoverOn5xx: a pooled request fails over from a 500-ing backend,
// streaming and non-streaming.
func TestFailoverOn5xx(t *testing.T) {
	bad := fakebackend.New("bad", testModel, 1, 0)
	defer bad.Close()
	bad.SetFailStatus(http.StatusInternalServerError)
	good := fakebackend.New("good", testModel, 1, 0)
	defer good.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: bad
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
      - name: good
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 100
`, testModel, bad.BaseURL(), testModel, good.BaseURL())
	p := startProxy(t, cfg)

	// Non-streaming.
	resp, data := post(t, p, "qwen-pool")
	if resp.StatusCode != 200 {
		t.Fatalf("json: status %d (%s), want 200 via failover", resp.StatusCode, data)
	}
	if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/good" {
		t.Errorf("json served by %q, want good", got)
	}

	// Streaming.
	sreq := fmt.Sprintf(`{"model":%q,"stream":true,"messages":[{"role":"user","content":"ping"}]}`, "qwen-pool")
	resp2, data2 := postRaw(t, p, sreq)
	if resp2.StatusCode != 200 {
		t.Fatalf("stream: status %d, want 200", resp2.StatusCode)
	}
	// The fake streams "po" and "ng" as separate chunks; assert content
	// arrived and no SSE error event did.
	if !strings.Contains(string(data2), `"content":"po"`) || strings.Contains(string(data2), `"error"`) {
		t.Errorf("stream body %s, want pong chunks without error events", data2)
	}
	if got := resp2.Header.Get("X-Harp-Backend"); got != "qwen-pool/good" {
		t.Errorf("stream served by %q, want good", got)
	}
	if bad.RequestCount() != 2 {
		t.Errorf("bad backend saw %d requests, want 2 (json + stream)", bad.RequestCount())
	}
}

// TestNoFailoverOn4xx: caller-fault statuses surface from the first
// backend; no failover is attempted.
func TestNoFailoverOn4xx(t *testing.T) {
	bad := fakebackend.New("bad", testModel, 1, 0)
	defer bad.Close()
	bad.SetFailStatus(http.StatusBadRequest)
	good := fakebackend.New("good", testModel, 1, 0)
	defer good.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: bad
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
      - name: good
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 100
`, testModel, bad.BaseURL(), testModel, good.BaseURL())
	p := startProxy(t, cfg)

	resp, data := post(t, p, "qwen-pool")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d (%s), want 400 relayed as-is", resp.StatusCode, data)
	}
	if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/bad" {
		t.Errorf("served by %q, want bad (no failover on 4xx)", got)
	}
	if good.RequestCount() != 0 {
		t.Errorf("good backend saw %d requests, want 0", good.RequestCount())
	}
}

// TestPassive5xxOpensCircuit: backend 5xx responses count toward the
// breaker (the M0 gap: only transport failures used to count). A
// single-node pool relays each 500 (no failover target) until parked.
func TestPassive5xxOpensCircuit(t *testing.T) {
	bad := fakebackend.New("bad", testModel, 1, 0)
	defer bad.Close()
	bad.SetFailStatus(http.StatusInternalServerError)
	cfg := fmt.Sprintf(`
pools:
  - name: bad-pin
    nodes:
      - name: bad
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
`, testModel, bad.BaseURL())
	p := startProxy(t, cfg)

	for i := 1; i <= 3; i++ {
		resp, _ := post(t, p, "bad-pin")
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("request %d: status %d, want 500 relayed", i, resp.StatusCode)
		}
	}
	waitState(t, p, "bad-pin/bad", "down", 2*time.Second)
	resp, data := post(t, p, "bad-pin")
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d (%s), want 503 circuit_open", resp.StatusCode, data)
	}
	if code := errCode(t, data); code != "circuit_open" {
		t.Errorf("error code = %q, want circuit_open", code)
	}
}

// TestCompatTranslationE2E: the proxy rewrites requests per backend compat
// (field rename, developer→system, thinking patch) before forwarding.
func TestCompatTranslationE2E(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 0)
	defer f.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: only
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
        compat:
          maxTokensField: max_tokens
          supportsDeveloperRole: false
          thinking:
            none: { chat_template_kwargs: { enable_thinking: false } }
`, testModel, f.BaseURL())
	p := startProxy(t, cfg)

	body := `{"model":"qwen-pool","messages":[{"role":"developer","content":"hi"}],"max_completion_tokens":64,"reasoning_effort":"none","temperature":0.7}`
	resp, data := postRaw(t, p, body)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d (%s)", resp.StatusCode, data)
	}
	raw := f.LastRaw()
	var m map[string]any
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatalf("backend received invalid JSON: %s", raw)
	}
	if _, ok := m["max_completion_tokens"]; ok {
		t.Error("backend received max_completion_tokens, want max_tokens")
	}
	if m["max_tokens"] != float64(64) {
		t.Errorf("max_tokens = %v, want 64", m["max_tokens"])
	}
	msgs, _ := m["messages"].([]any)
	if len(msgs) == 0 {
		t.Fatal("no messages at backend")
	}
	if role := msgs[0].(map[string]any)["role"]; role != "system" {
		t.Errorf("role = %v, want system", role)
	}
	ctk, ok := m["chat_template_kwargs"].(map[string]any)
	if !ok || ctk["enable_thinking"] != false {
		t.Errorf("thinking patch missing: %v", m["chat_template_kwargs"])
	}
	if m["reasoning_effort"] != "none" {
		t.Error("reasoning_effort should pass through")
	}
	if m["temperature"] != 0.7 {
		t.Error("unrelated field lost")
	}
}

// TestFailoverExhaustsCandidates reproduces the 2026-12-09 live incident:
// two of three backends dark, one healthy — a retry budget smaller than
// the candidate count 502s while a healthy node sits untried (weight-
// ordered failover tries the dark high-weight nodes first). A budget
// equal to the candidate count reaches the healthy node. (Dead nodes
// refuse instantly here; on the LAN a dark NIC burns the connect
// timeout instead.)
func TestFailoverExhaustsCandidates(t *testing.T) {
	a := fakebackend.New("dead-a", testModel, 1, 5*time.Millisecond)
	defer a.Close()
	b := fakebackend.New("dead-b", testModel, 1, 5*time.Millisecond)
	defer b.Close()
	alive := fakebackend.New("alive", testModel, 1, 5*time.Millisecond)
	defer alive.Close()
	a.Kill()
	b.Kill()

	cfg := func(maxAttempts int) string {
		return fmt.Sprintf(`
defaults:
  connect_timeout: 2s
  retry:
    max_attempts: %d
pools:
  - name: qwen-pool
    nodes:
      - name: dead-a
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
      - name: dead-b
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
      - name: alive
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 100
`, maxAttempts, testModel, a.BaseURL(), testModel, b.BaseURL(), testModel, alive.BaseURL())
	}

	// Budget 2: the two dark attempts exhaust it → 502 despite alive
	// being up (the incident).
	p2 := startProxy(t, cfg(2))
	resp, data := post(t, p2, "qwen-pool")
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("budget 2: status %d (%s), want 502", resp.StatusCode, data)
	}
	resp.Body.Close()

	// Budget 3 (== candidates): the request reaches the healthy node.
	p3 := startProxy(t, cfg(3))
	resp, data = post(t, p3, "qwen-pool")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("budget 3: status %d (%s), want 200", resp.StatusCode, data)
	}
	resp.Body.Close()
	if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/alive" {
		t.Errorf("budget 3: routed to %q, want alive", got)
	}
}
