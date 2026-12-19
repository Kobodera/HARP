// M3 suite: scheduling invariants under concurrent load, kill/recovery,
// and observability (DESIGN §10, milestone M3). These tests hammer the
// proxy with parallel requests against fake backends and assert the
// invariants that matter in production: the slot cap never breaks, queue
// timeouts and cancellations behave, a dead node is parked and revived
// automatically, and /status + /metrics reflect reality.
package test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"harp/test/fakebackend"
)

// postCode posts one chat request without t.Fatal (goroutine-safe).
func postCode(p *proxy, model string) (int, error) {
	resp, err := http.Post(p.srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(chatBody(model)))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// TestStreamDecodeTpsSane guards the stream-telemetry bug found in live
// logs (2026-12-11): decode t/s duration must cover the full generation
// (the relay), not the response-header latency. The fake streams 4 chunks
// at 150ms each (~0.6s) and reports 2 completion tokens → t/s lands in
// single digits; the bug measured header latency (~ms) and reported
// thousands.
func TestStreamDecodeTpsSane(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 150*time.Millisecond)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	body := `{"model":"qwen-pool","messages":[{"role":"user","content":"ping"}],"max_tokens":16,"stream":true}`
	resp, data := postRaw(t, p, body)
	if resp.StatusCode != 200 {
		t.Fatalf("stream: status %d (%s)", resp.StatusCode, data)
	}
	resp.Body.Close()

	stResp, err := http.Get(p.srv.URL + "/status")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	defer stResp.Body.Close()
	var st struct {
		Backends []map[string]any `json:"backends"`
	}
	json.NewDecoder(stResp.Body).Decode(&st)
	if len(st.Backends) == 0 {
		t.Fatal("no backends in /status")
	}
	tps, _ := st.Backends[0]["avg_decode_tps"].(float64)
	if tps <= 0 {
		t.Errorf("decode tps = %v, want a positive sample", tps)
	}
	if tps >= 20 {
		t.Errorf("decode tps = %v — duration measured header latency, not generation?", tps)
	}
}

// TestQueuedStreamSurvivesKeepaliveTick reproduces the 2026-12-12 freeze:
// a queued streaming request's 10s keep-alive ticker used to fall out of
// the wait select, returning context.Canceled while leaving the waiter in
// the queue with its reaper timer stopped — an immortal zombie that could
// later be handed a freed slot whose token was then lost forever (the
// lease landed in a dead goroutine's channel). Under multi-agent load the
// tokens drained and the whole pool froze. The waiter must now survive the
// tick, stay queued, and get served when the slot frees.
func TestQueuedStreamSurvivesKeepaliveTick(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 12*time.Second)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	// A takes the single slot for ~12s (JSON delay).
	go func() {
		resp, err := http.Post(p.srv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(chatBody("qwen-pool")))
		if err != nil {
			return
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
	}()

	time.Sleep(500 * time.Millisecond) // A holds the slot now

	// B queues as a stream; its first keep-alive tick lands ~10s after
	// it enqueues — before A frees the slot at ~12s.
	doneB := make(chan struct{})
	var bStatus int
	var bBody []byte
	go func() {
		defer close(doneB)
		req, err := http.NewRequest(http.MethodPost, p.srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"qwen-pool","messages":[{"role":"user","content":"ping"}],"max_tokens":16,"stream":true}`))
		if err != nil {
			return
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		bStatus = resp.StatusCode
		bBody, _ = io.ReadAll(resp.Body)
	}()

	time.Sleep(500 * time.Millisecond)
	f.SetDelay(10 * time.Millisecond) // B's post-handoff chunks are fast

	// t≈11s: past B's first tick (~10.5s), before A frees (~12s). The bug
	// had returned B's response here with an SSE error event.
	time.Sleep(10 * time.Second)
	select {
	case <-doneB:
		t.Fatalf("queued stream died at its keep-alive tick (status %d, body %.200s)", bStatus, bBody)
	default: // still queued — correct
	}

	// A frees the slot; the handoff must serve B.
	select {
	case <-doneB:
	case <-time.After(10 * time.Second):
		t.Fatal("queued stream never served after slot freed")
	}
	if bStatus != http.StatusOK {
		t.Fatalf("status %d, want 200", bStatus)
	}
	body := string(bBody)
	if !strings.Contains(body, "harp queued") {
		t.Error("no keep-alive comment in body — hold path not exercised?")
	}
	if strings.Contains(body, `"error"`) {
		t.Errorf("error event in stream: %.200s", body)
	}
	if !strings.Contains(body, "chat.completion.chunk") {
		t.Errorf("no content chunks relayed: %.200s", body)
	}
}

// TestSlotInvariantUnderLoad fires 24 concurrent requests at a 1-slot
// backend: the queue must hold them all and the backend must never see
// more than one at a time.
func TestSlotInvariantUnderLoad(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 25*time.Millisecond)
	defer f.Close()
	p := startProxy(t, singleCfgQ(f, "hold", "30s", 64))

	const n = 24
	codes := make([]int, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			codes[i], errs[i] = postCode(p, "qwen-pool")
		}(i)
	}
	wg.Wait()

	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("request %d: %v", i, errs[i])
		}
		if codes[i] != 200 {
			t.Fatalf("request %d: status %d, want 200", i, codes[i])
		}
	}
	if f.MaxConcurrency() != 1 {
		t.Errorf("max concurrency observed %d, want exactly 1", f.MaxConcurrency())
	}
	if f.Overserved() != 0 {
		t.Errorf("backend overserved %d requests (proxy slot bug)", f.Overserved())
	}
	if f.RequestCount() != n {
		t.Errorf("backend served %d requests, want %d", f.RequestCount(), n)
	}
}

// TestCancelUnderLoadFreesSlots cancels two in-flight requests midway and
// checks the freed slots go to the queued requests — cancellations must
// never wedge the queue.
func TestCancelUnderLoadFreesSlots(t *testing.T) {
	f := fakebackend.New("only", testModel, 2, 1500*time.Millisecond)
	defer f.Close()
	// Proxy capacity must match the fake's slots: 2 in flight, queue for
	// the rest. (singleCfgQ hardcodes 1 slot — not usable here.)
	cfg := fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: only
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 2
        weight: 175
defaults:
  queue:
    mode: hold
    max_wait: 30s
    max_depth: 64
affinity:
  enabled: false
`, testModel, f.BaseURL())
	p := startProxy(t, cfg)

	type result struct {
		code int
		err  error
	}
	long := make([]result, 2)
	cancels := make([]context.CancelFunc, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancels[i] = cancel
		wg.Add(1)
		go func(i int, ctx context.Context) {
			defer wg.Done()
			req, err := http.NewRequest(http.MethodPost, p.srv.URL+"/v1/chat/completions",
				strings.NewReader(chatBody("qwen-pool")))
			if err != nil {
				long[i].err = err
				return
			}
			req = req.WithContext(ctx)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				long[i].err = err
				return
			}
			defer resp.Body.Close()
			io.Copy(io.Discard, resp.Body)
			long[i].code = resp.StatusCode
		}(i, ctx)
	}

	time.Sleep(300 * time.Millisecond) // both slots occupied, mid-generation
	cancels[0]()
	cancels[1]()

	// Queue two more; after the cancels free the slots they must run.
	const n2 = 2
	short := make([]result, n2)
	for i := 0; i < n2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			short[i].code, short[i].err = postCode(p, "qwen-pool")
		}(i)
	}
	wg.Wait()

	for i := 0; i < 2; i++ {
		if long[i].err == nil {
			t.Errorf("cancelled request %d: want transport error, got status %d", i, long[i].code)
		}
	}
	for i := 0; i < n2; i++ {
		if short[i].err != nil || short[i].code != 200 {
			t.Errorf("post-cancel request %d: code %d err %v, want 200", i, short[i].code, short[i].err)
		}
	}
	if f.MaxConcurrency() > 2 {
		t.Errorf("max concurrency %d > 2", f.MaxConcurrency())
	}
	if f.Cancelled() != 2 {
		t.Errorf("backend saw %d cancellations, want 2", f.Cancelled())
	}
	if f.Overserved() != 0 {
		t.Errorf("backend overserved %d requests", f.Overserved())
	}
}

// TestKillRecoveryAutomatic is the M2 acceptance criterion end to end:
// a backend dies mid-run (connections reset, dials refused), the proxy
// keeps serving through failover and then the parked circuit, the node
// comes back on the same address, and the circuit closes itself — no
// proxy restart, no manual intervention.
func TestKillRecoveryAutomatic(t *testing.T) {
	victim := fakebackend.New("victim", testModel, 1, 5*time.Millisecond)
	defer victim.Close()
	rescue := fakebackend.New("rescue", testModel, 1, 5*time.Millisecond)
	defer rescue.Close()
	cfg := fmt.Sprintf(`
defaults:
  connect_timeout: 2s
  health:
    interval: 200ms
    timeout: 1s
    probe_threshold: 2
    request_threshold: 3
    cooldown: 1s
pools:
  - name: qwen-pool
    nodes:
      - name: victim
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
      - name: rescue
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 100
`, testModel, victim.BaseURL(), testModel, rescue.BaseURL())
	p := startProxy(t, cfg)
	p.startProbes()

	// Warm-up: victim carries the higher weight, so it takes traffic.
	for i := 0; i < 3; i++ {
		resp, _ := post(t, p, "qwen-pool")
		if resp.StatusCode != 200 {
			t.Fatalf("warm-up request %d: status %d", i, resp.StatusCode)
		}
		if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/victim" {
			t.Fatalf("warm-up routed to %q, want victim", got)
		}
		resp.Body.Close()
	}

	// Kill victim mid-run and keep requesting for a few seconds: every
	// request must still succeed (failover, then circuit-open skip).
	victim.Kill()
	deadline := time.Now().Add(5 * time.Second)
	served := map[string]int{}
	for time.Now().Before(deadline) {
		resp, data := post(t, p, "qwen-pool")
		if resp.StatusCode != 200 {
			t.Fatalf("request during kill window: status %d (%s)", resp.StatusCode, data)
		}
		served[resp.Header.Get("X-Harp-Backend")]++
		resp.Body.Close()
	}
	waitState(t, p, "qwen-pool/victim", "open", 3*time.Second)
	if served["qwen-pool/rescue"] == 0 {
		t.Fatalf("no traffic reached rescue during kill window (served: %v)", served)
	}

	// Revive on the same address; after the cooldown the half-open probe
	// closes the circuit and victim returns to rotation.
	if err := victim.Revive(); err != nil {
		t.Fatal(err)
	}
	waitState(t, p, "qwen-pool/victim", "up", 15*time.Second)

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, _ := post(t, p, "qwen-pool")
		if resp.StatusCode != 200 {
			t.Fatalf("post-recovery request: status %d", resp.StatusCode)
		}
		id := resp.Header.Get("X-Harp-Backend")
		resp.Body.Close()
		if id == "qwen-pool/victim" {
			return // recovered and back in rotation ✓
		}
	}
	t.Fatal("victim never returned to rotation after recovery")
}

// TestMetricsUnderLoad checks that /status and /metrics reflect reality
// while requests are in flight and afterwards: inflight gauges track the
// load, the request counter matches exactly what was served, and the
// exposition carries the §10 metric families.
func TestMetricsUnderLoad(t *testing.T) {
	f := fakebackend.New("only", testModel, 2, 150*time.Millisecond)
	defer f.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: only
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 2
        weight: 175
defaults:
  queue:
    mode: hold
    max_wait: 30s
    max_depth: 64
`, testModel, f.BaseURL())
	p := startProxy(t, cfg)

	const n = 6
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			postCode(p, "qwen-pool")
		}()
	}

	// While requests are in flight, /status must show real inflight.
	seenInflight := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !seenInflight {
		resp, err := http.Get(p.srv.URL + "/status")
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		var st struct {
			Backends []map[string]any `json:"backends"`
		}
		json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		for _, b := range st.Backends {
			if v, ok := b["inflight"].(float64); ok && v >= 1 {
				seenInflight = true
			}
		}
	}
	if !seenInflight {
		t.Error("/status never showed inflight >= 1 under load")
	}

	wg.Wait()

	// After completion: inflight back to zero.
	resp, err := http.Get(p.srv.URL + "/status")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	var st struct {
		Backends []map[string]any `json:"backends"`
	}
	json.NewDecoder(resp.Body).Decode(&st)
	resp.Body.Close()
	for _, b := range st.Backends {
		if v, ok := b["inflight"].(float64); ok && v != 0 {
			t.Errorf("backend %v: inflight %v after load, want 0", b["id"], v)
		}
	}

	// Scrape /metrics and check the exposition.
	mresp, err := http.Get(p.srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("metrics: %v", err)
	}
	defer mresp.Body.Close()
	if ct := mresp.Header.Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Errorf("metrics content-type %q", ct)
	}
	body, _ := io.ReadAll(mresp.Body)
	m := string(body)
	// The model label is the name the client requested ("qwen-pool", the
	// pool name), not the node's model id; the backend label is pool/node.
	for _, want := range []string{
		"# TYPE harp_requests_total counter",
		`harp_requests_total{backend="qwen-pool/only",model="qwen-pool"`,
		`harp_backend_inflight{backend="qwen-pool/only"} 0`,
		`harp_backend_state{backend="qwen-pool/only",state="up"} 1`,
		"harp_queue_depth 0",
		`harp_decode_tps{backend="qwen-pool/only"}`,
		"harp_request_duration_seconds_bucket",
		`le="+Inf"`,
		"harp_uptime_seconds",
		`harp_affinity_hits_total{result="`,
	} {
		if !strings.Contains(m, want) {
			t.Errorf("metrics missing %q:\n%s", want, m)
		}
	}
	// Count consistency: exactly n ok requests recorded for this backend.
	wantLine := fmt.Sprintf(
		`harp_requests_total{backend="qwen-pool/only",model="qwen-pool",outcome="ok",status="200",stream="false"} %d`,
		n)
	if !strings.Contains(m, wantLine) {
		t.Errorf("metrics missing exact counter line %q:\n%s", wantLine, m)
	}
}
