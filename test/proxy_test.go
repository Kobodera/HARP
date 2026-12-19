// Package test holds end-to-end tests running AgentProxy against
// in-process fake OpenAI-compatible backends.
package test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"harp/internal/api"
	"harp/internal/config"
	"harp/internal/scheduler"
	"harp/test/fakebackend"
)

const testModel = "qwen4-35b-a3b"

type proxy struct {
	srv *httptest.Server
	api *api.Server
	ctx context.Context
}

func startProxy(t *testing.T, cfgText string) *proxy {
	t.Helper()
	path := filepath.Join(t.TempDir(), "harp.yaml")
	if err := os.WriteFile(path, []byte(cfgText), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	sched, err := scheduler.New(cfg)
	if err != nil {
		t.Fatalf("scheduler: %v", err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	srv := api.New(cfg, sched, log)
	srv.SetConfigPath(path) // reload tests write back through this path
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return &proxy{srv: ts, api: srv, ctx: ctx}
}

// startProbes opts this test into the active health-probe loop (DESIGN
// §8.1). Tests that don't call it run with probes off, keeping passive
// breaker behavior deterministic.
func (p *proxy) startProbes() {
	p.api.StartProbes(p.ctx)
}

func chatBody(model string) string {
	return fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}],"max_tokens":16}`, model)
}

func chatBodyContent(model, content string) string {
	return fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"max_tokens":16}`, model, content)
}

// turnBody builds a conversation with a fixed system+first-user fingerprint
// plus extra user turns; the affinity key stays identical across turns.
func turnBody(model string, extraUsers ...string) string {
	msgs := []string{`{"role":"system","content":"SYS"}`, `{"role":"user","content":"FIRST"}`}
	for _, u := range extraUsers {
		msgs = append(msgs, fmt.Sprintf(`{"role":"user","content":%q}`, u))
	}
	return fmt.Sprintf(`{"model":%q,"messages":[%s],"max_tokens":64}`, model, strings.Join(msgs, ","))
}

func postRaw(t *testing.T, p *proxy, body string) (*http.Response, []byte) {
	t.Helper()
	resp, err := http.Post(p.srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp, data
}

func post(t *testing.T, p *proxy, model string) (*http.Response, []byte) {
	return postRaw(t, p, chatBody(model))
}

func postHeaders(t *testing.T, p *proxy, body string, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, p.srv.URL+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp, data
}

// postAsync fires a request in the background and reports its status code
// on done (-1 on transport error).
func postAsync(p *proxy, body string, done chan<- int) {
	go func() {
		resp, err := http.Post(p.srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			done <- -1
			return
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
		done <- resp.StatusCode
	}()
}

func postHeadersAsync(p *proxy, body string, headers map[string]string, done chan<- int) {
	go func() {
		req, err := http.NewRequest(http.MethodPost, p.srv.URL+"/v1/chat/completions", strings.NewReader(body))
		if err != nil {
			done <- -1
			return
		}
		req.Header.Set("Content-Type", "application/json")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			done <- -1
			return
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
		done <- resp.StatusCode
	}()
}

func get(t *testing.T, p *proxy, path string) (*http.Response, []byte) {
	t.Helper()
	resp, err := http.Get(p.srv.URL + path)
	if err != nil {
		t.Fatalf("get %s: %v", path, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp, data
}

func concurrentPosts(p *proxy, n int, model string) []int {
	codes := make([]int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp, err := http.Post(p.srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody(model)))
			if err != nil {
				codes[i] = -1
				return
			}
			defer resp.Body.Close()
			io.Copy(io.Discard, resp.Body)
			codes[i] = resp.StatusCode
		}(i)
	}
	wg.Wait()
	return codes
}

func fleetCfg(f1, f2 *fakebackend.Fake) string {
	return fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  connect_timeout: 2s
pools:
  - name: qwen-pool
    nodes:
      - name: fast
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
}

// fleetCfgPin gives the fast node a one-node pool of its own ("fast-pin" —
// a former "special" is now just a pool with one node); the bulk node stays
// in the qwen-pool. The two pools share no candidates.
func fleetCfgPin(f1, f2 *fakebackend.Fake) string {
	return fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  connect_timeout: 2s
pools:
  - name: fast-pin
    nodes:
      - name: fast
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
  - name: qwen-pool
    nodes:
      - name: bulk
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 100
`, testModel, f1.BaseURL(), testModel, f2.BaseURL())
}

// fleetCfgA enables affinity explicitly for stickiness tests.
func fleetCfgA(f1, f2 *fakebackend.Fake) string {
	return fleetCfg(f1, f2) + "\naffinity:\n  enabled: true\n"
}

func singleCfg(f *fakebackend.Fake) string {
	return fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: qwen-pool
    nodes:
      - name: only
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
`, testModel, f.BaseURL())
}

func singleCfgQ(f *fakebackend.Fake, queueMode, maxWait string, maxDepth int) string {
	return fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: only
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
defaults:
  queue:
    mode: %s
    max_wait: %s
    max_depth: %d
affinity:
  enabled: false
`, testModel, f.BaseURL(), queueMode, maxWait, maxDepth)
}

// --- config ---------------------------------------------------------------

func TestNormalizeBaseURL(t *testing.T) {
	cases := []struct{ in, want string }{
		{"http://h:8080", "http://h:8080/v1"},
		{"http://h:8080/", "http://h:8080/v1"},
		{"http://h:8080/v1", "http://h:8080/v1"},
		{"http://h:8080/v1/", "http://h:8080/v1"},
		{"  http://h:8080/v1  ", "http://h:8080/v1"},
		{"https://h:443/v1", "https://h:443/v1"},
	}
	for _, c := range cases {
		got, err := config.NormalizeBaseURL(c.in)
		if err != nil || got != c.want {
			t.Errorf("NormalizeBaseURL(%q) = %q, %v; want %q", c.in, got, err, c.want)
		}
	}
	for _, bad := range []string{"", "   ", "ftp://h:8080", "http://"} {
		if _, err := config.NormalizeBaseURL(bad); err == nil {
			t.Errorf("NormalizeBaseURL(%q): expected error", bad)
		}
	}
}

func TestConfigValidation(t *testing.T) {
	bad := map[string]string{
		"no pools":                `listen: ":0"`,
		"node without url":        "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        max_concurrency: 1\n",
		"node without model":      "pools:\n  - name: p\n    nodes:\n      - name: a\n        base_urls: [http://h:1]\n        max_concurrency: 1\n",
		"missing max_concurrency": "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        base_urls: [http://h:1]\n",
		"duplicate pool names":    "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        base_urls: [http://h:1]\n        max_concurrency: 1\n  - name: p\n    nodes:\n      - name: b\n        model: m\n        base_urls: [http://h:2]\n        max_concurrency: 1\n",
		"duplicate node names":    "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        base_urls: [http://h:1]\n        max_concurrency: 1\n      - name: a\n        model: n\n        base_urls: [http://h:2]\n        max_concurrency: 1\n",
		"negative weight":         "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        base_urls: [http://h:1]\n        weight: -2\n        max_concurrency: 1\n",
		"bad queue mode":          "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        base_urls: [http://h:1]\n        max_concurrency: 1\ndefaults:\n  queue:\n    mode: turbo\n",
		"bad connect timeout":     "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        base_urls: [http://h:1]\n        max_concurrency: 1\ndefaults:\n  connect_timeout: 5 parsecs\n",
		"bad effort":              "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        base_urls: [http://h:1]\n        max_concurrency: 1\n        effort: insane\n",
		"bad affinity ttl":        "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        base_urls: [http://h:1]\n        max_concurrency: 1\naffinity:\n  ttl: notaduration\n",
		"negative max entries":    "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        base_urls: [http://h:1]\n        max_concurrency: 1\naffinity:\n  max_entries: -1\n",
	}
	for name, text := range bad {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "c.yaml")
			if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := config.Load(path); err == nil {
				t.Fatal("expected validation error, got nil")
			}
		})
	}

	good := "pools:\n  - name: p\n    nodes:\n      - name: a\n        model: m\n        base_url: http://h:8080\n        max_concurrency: 1\n"
	path := filepath.Join(t.TempDir(), "c.yaml")
	if err := os.WriteFile(path, []byte(good), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if got := cfg.Pools[0].Nodes[0].Endpoints(); len(got) != 1 || got[0] != "http://h:8080/v1" {
		t.Fatalf("endpoint normalization failed: %v", got)
	}
	if cfg.Listen != ":8787" {
		t.Fatalf("default listen = %q, want :8787", cfg.Listen)
	}
	if cfg.DialTimeout() != 5*time.Second {
		t.Fatalf("default dial timeout = %v, want 5s", cfg.DialTimeout())
	}
	if !cfg.AffinityEnabled() {
		t.Fatal("affinity should default to enabled")
	}
	if cfg.AffinityTTL() != 2*time.Hour {
		t.Fatalf("default affinity ttl = %v, want 2h", cfg.AffinityTTL())
	}

	// An empty pool is a valid transient state (admin plane creates pools
	// before their first node exists); routing to it fails fast at runtime.
	emptyPath := filepath.Join(t.TempDir(), "empty.yaml")
	if err := os.WriteFile(emptyPath, []byte("pools:\n  - name: placeholder\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := config.Load(emptyPath); err != nil {
		t.Fatalf("empty pool should be valid, got %v", err)
	}

	// A pool whose nodes are all disabled is also valid (the admin toggle
	// can park every node during maintenance); routing fails fast.
	parkedPath := filepath.Join(t.TempDir(), "parked.yaml")
	parked := "pools:\n  - name: p\n    nodes:\n      - name: a\n        enabled: false\n        model: m\n        base_urls: [http://h:1]\n        max_concurrency: 1\n"
	if err := os.WriteFile(parkedPath, []byte(parked), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := config.Load(parkedPath); err != nil {
		t.Fatalf("all-disabled pool should be valid, got %v", err)
	}
}

// --- model listing & resolution -------------------------------------------

func TestModelsEndpoint(t *testing.T) {
	f1 := fakebackend.New("fast", testModel, 1, 0)
	defer f1.Close()
	f2 := fakebackend.New("bulk", testModel, 1, 0)
	defer f2.Close()
	p := startProxy(t, fleetCfgPin(f1, f2))

	resp, data := get(t, p, "/v1/models")
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var listing struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &listing); err != nil {
		t.Fatalf("decode listing: %v", err)
	}
	// Pool names are the only requestable names (DESIGN §5.2): the list is
	// exactly the declared pools, in config order — canonical model ids
	// never appear.
	var got []string
	for _, m := range listing.Data {
		got = append(got, m.ID)
	}
	if len(got) != 2 || got[0] != "fast-pin" || got[1] != "qwen-pool" {
		t.Errorf("models list = %v, want [fast-pin qwen-pool]", got)
	}
	for _, m := range listing.Data {
		if m.ID == testModel {
			t.Errorf("canonical model id %q must not be listed", testModel)
		}
	}
}

func TestUnknownModel404(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 0)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	resp, data := post(t, p, "gpt-9")
	if resp.StatusCode != 404 {
		t.Fatalf("status %d, want 404", resp.StatusCode)
	}
	body := string(data)
	// The error names the code and echoes the requested model, but must NOT
	// list available models (info-leak hardening, 2026-12-19 security audit).
	if !strings.Contains(body, "model_not_found") || !strings.Contains(body, "gpt-9") {
		t.Errorf("error body should name the code and the requested model: %s", body)
	}
	if strings.Contains(body, "qwen-pool") {
		t.Errorf("error body must not list available models: %s", body)
	}
}

// --- slot invariant ---------------------------------------------------------

func TestSlotInvariantSingleBackend(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 150*time.Millisecond)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	codes := concurrentPosts(p, 5, "qwen-pool")
	for i, c := range codes {
		if c != 200 {
			t.Errorf("request %d: status %d, want 200", i, c)
		}
	}
	if f.MaxConcurrency() != 1 {
		t.Errorf("max concurrency observed: %d, want 1", f.MaxConcurrency())
	}
	if f.Overserved() != 0 {
		t.Error("backend rejected requests: the proxy oversubscribed it")
	}
	if f.RequestCount() != 5 {
		t.Errorf("requests seen: %d, want 5", f.RequestCount())
	}
}

func TestSlotInvariantTwoBackends(t *testing.T) {
	f1 := fakebackend.New("fast", testModel, 1, 150*time.Millisecond)
	defer f1.Close()
	f2 := fakebackend.New("bulk", testModel, 1, 150*time.Millisecond)
	defer f2.Close()
	p := startProxy(t, fleetCfg(f1, f2))

	codes := concurrentPosts(p, 4, "qwen-pool")
	for i, c := range codes {
		if c != 200 {
			t.Errorf("request %d: status %d, want 200", i, c)
		}
	}
	if f1.MaxConcurrency() > 1 || f2.MaxConcurrency() > 1 {
		t.Errorf("concurrency exceeded: fast=%d bulk=%d", f1.MaxConcurrency(), f2.MaxConcurrency())
	}
	if f1.Overserved() != 0 || f2.Overserved() != 0 {
		t.Error("a backend rejected requests: the proxy oversubscribed it")
	}
	if total := f1.RequestCount() + f2.RequestCount(); total != 4 {
		t.Errorf("total requests across fleet: %d, want 4", total)
	}
}

func TestHoldWhenAllSlotsBusy(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 400*time.Millisecond)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	start := time.Now()
	codes := concurrentPosts(p, 2, "qwen-pool")
	elapsed := time.Since(start)

	for i, c := range codes {
		if c != 200 {
			t.Errorf("request %d: status %d, want 200 (hold semantics)", i, c)
		}
	}
	if f.MaxConcurrency() != 1 {
		t.Errorf("max concurrency observed: %d, want 1", f.MaxConcurrency())
	}
	if elapsed > 5*time.Second {
		t.Errorf("hold took too long: %v", elapsed)
	}
}

// --- routing ----------------------------------------------------------------

func TestRoutesToIdleBackendWhenBusy(t *testing.T) {
	f1 := fakebackend.New("fast", testModel, 1, 500*time.Millisecond)
	defer f1.Close()
	f2 := fakebackend.New("bulk", testModel, 1, 10*time.Millisecond)
	defer f2.Close()
	p := startProxy(t, fleetCfg(f1, f2))

	type res struct {
		backend string
		status  int
	}
	done := make(chan res, 1)
	go func() {
		resp, err := http.Post(p.srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("qwen-pool")))
		if err != nil {
			done <- res{"", -1}
			return
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
		done <- res{resp.Header.Get("X-Harp-Backend"), resp.StatusCode}
	}()

	time.Sleep(150 * time.Millisecond) // r1 now holds fast's only slot

	resp2, _ := post(t, p, "qwen-pool")
	if got := resp2.Header.Get("X-Harp-Backend"); got != "qwen-pool/bulk" {
		t.Errorf("second request routed to %q, want bulk (fast is busy)", got)
	}

	r1 := <-done
	if r1.status != 200 || r1.backend != "qwen-pool/fast" {
		t.Errorf("first request: status %d backend %q, want 200/fast", r1.status, r1.backend)
	}
}

// TestSingleNodePoolServesOnlyItsNode: a former "special" is now just a
// one-node pool — its node receives exactly the traffic for that pool name.
func TestSingleNodePoolServesOnlyItsNode(t *testing.T) {
	f1 := fakebackend.New("fast", testModel, 1, 0)
	defer f1.Close()
	f2 := fakebackend.New("bulk", testModel, 1, 0)
	defer f2.Close()
	p := startProxy(t, fleetCfgPin(f1, f2))

	resp, _ := post(t, p, "fast-pin")
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Harp-Backend"); got != "fast-pin/fast" {
		t.Errorf("one-node pool request routed to %q, want fast-pin/fast", got)
	}
	if f2.RequestCount() != 0 {
		t.Error("request leaked to the other pool's backend")
	}
}

// TestPoolCandidatesNeverLeakAcrossPools: a node listed in one pool never
// receives another pool's traffic even while idle — pools share nothing.
func TestPoolCandidatesNeverLeakAcrossPools(t *testing.T) {
	f1 := fakebackend.New("fast", testModel, 1, 0)
	defer f1.Close()
	f2 := fakebackend.New("bulk", testModel, 1, 0)
	defer f2.Close()
	p := startProxy(t, fleetCfgPin(f1, f2))

	// Several pool requests: fast has the higher weight and would normally
	// take the first slots, but it belongs to the other pool — bulk must
	// serve everything.
	for i := 0; i < 3; i++ {
		resp, _ := post(t, p, "qwen-pool")
		if resp.StatusCode != 200 {
			t.Fatalf("request %d: status %d", i, resp.StatusCode)
		}
		if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/bulk" {
			t.Errorf("request %d routed to %q, want qwen-pool/bulk (fast is in the other pool)", i, got)
		}
	}
	if f1.RequestCount() != 0 {
		t.Errorf("other pool's backend saw %d requests, want 0", f1.RequestCount())
	}
}

// TestSingleNodePoolNeverFailsOver: a single-candidate pool has no
// failover target — a dead node surfaces its error instead of routing
// somewhere else.
func TestSingleNodePoolNeverFailsOver(t *testing.T) {
	f := fakebackend.New("alive", testModel, 1, 0)
	defer f.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: dead-pin
    nodes:
      - name: dead
        model: "%s"
        base_urls: ["http://127.0.0.1:1/v1"]
        max_concurrency: 1
        weight: 175
  - name: qwen-pool
    nodes:
      - name: alive
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
`, testModel, testModel, f.BaseURL())
	p := startProxy(t, cfg)

	resp, _ := post(t, p, "dead-pin")
	if resp.StatusCode != 502 {
		t.Errorf("single-node pool request to dead node: status %d, want 502 (no failover)", resp.StatusCode)
	}
}

func TestEndpointFailover(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 0)
	defer f.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: dual
        model: "%s"
        base_urls: ["http://127.0.0.1:1/v1", "%s"]
        max_concurrency: 1
        weight: 175
`, testModel, f.BaseURL())
	p := startProxy(t, cfg)

	resp, _ := post(t, p, "qwen-pool")
	if resp.StatusCode != 200 {
		t.Fatalf("status %d, want 200 via fallback endpoint", resp.StatusCode)
	}
	if f.RequestCount() != 1 {
		t.Errorf("backend saw %d requests, want 1", f.RequestCount())
	}
}

// --- cancellation ------------------------------------------------------------

func TestClientCancelPropagates(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 5*time.Second)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		p.srv.URL+"/v1/chat/completions", strings.NewReader(chatBody("qwen-pool")))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		resp.Body.Close()
		t.Fatal("expected client error after context timeout")
	}

	deadline := time.Now().Add(3 * time.Second)
	for f.Cancelled() == 0 && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if f.Cancelled() == 0 {
		t.Fatal("cancellation did not propagate to the backend")
	}
}

func TestClientCancelDoesNotDegrade(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 2*time.Second)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	// Three consecutive client disconnects must not trip the degradation
	// gate: the backend did nothing wrong.
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost,
			p.srv.URL+"/v1/chat/completions", strings.NewReader(chatBody("qwen-pool")))
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
		cancel()
	}
	time.Sleep(400 * time.Millisecond) // let the classifications land

	_, data := get(t, p, "/status")
	var st struct {
		Backends []map[string]any `json:"backends"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if len(st.Backends) != 1 {
		t.Fatalf("backends: %d", len(st.Backends))
	}
	if st.Backends[0]["state"] != "up" {
		t.Errorf("state = %v after 3 client cancels, want up", st.Backends[0]["state"])
	}
	if st.Backends[0]["errors"] != float64(0) {
		t.Errorf("errors = %v after 3 client cancels, want 0", st.Backends[0]["errors"])
	}

	// And the next real request must succeed immediately.
	resp, _ := post(t, p, "qwen-pool")
	if resp.StatusCode != 200 {
		t.Errorf("post-cancel request: status %d, want 200", resp.StatusCode)
	}
}

// --- streaming (M1) -------------------------------------------------------------

func TestStreamRelay(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 30*time.Millisecond)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	body := `{"model":"qwen-pool","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	resp, err := http.Post(p.srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("content-type = %q, want text/event-stream", ct)
	}

	scanner := bufio.NewScanner(resp.Body)
	chunks := 0
	content := strings.Builder{}
	sawDone := false
	for scanner.Scan() {
		line := scanner.Text()
		payload, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		if payload == "[DONE]" {
			sawDone = true
			continue
		}
		chunks++
		var chunk struct {
			Model   string `json:"model"`
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			t.Fatalf("chunk not JSON: %v (%s)", err, payload)
		}
		if chunk.Model != "qwen-pool" {
			t.Errorf("chunk model = %q, want the requested name qwen-pool", chunk.Model)
		}
		for _, c := range chunk.Choices {
			content.WriteString(c.Delta.Content)
		}
	}
	if !sawDone {
		t.Error("missing data: [DONE]")
	}
	if chunks != 4 {
		t.Errorf("chunks = %d, want 4", chunks)
	}
	if content.String() != "pong" {
		t.Errorf("assembled content = %q, want pong", content.String())
	}
}

func TestStreamCancelMidway(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 400*time.Millisecond)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	ctx, cancel := context.WithTimeout(context.Background(), 650*time.Millisecond)
	defer cancel()
	body := `{"model":"qwen-pool","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		p.srv.URL+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		// Headers may arrive before the deadline; read until the stream breaks.
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
		}
		resp.Body.Close()
	}

	deadline := time.Now().Add(3 * time.Second)
	for f.Cancelled() == 0 && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if f.Cancelled() == 0 {
		t.Fatal("mid-stream cancellation did not reach the backend")
	}
}

func TestKeepAliveWhileQueued(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 600*time.Millisecond)
	defer f.Close()
	p := startProxy(t, singleCfgQ(f, "hold", "5s", 4))

	done := make(chan int, 1)
	postAsync(p, chatBody("qwen-pool"), done) // occupies the only slot
	time.Sleep(150 * time.Millisecond)

	body := `{"model":"qwen-pool","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	resp, err := http.Post(p.srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	if !scanner.Scan() {
		t.Fatal("no response lines")
	}
	first := scanner.Text()
	if !strings.HasPrefix(first, ": ") {
		t.Errorf("first line = %q, want a keep-alive comment", first)
	}
	sawData := false
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "data: ") {
			sawData = true
		}
	}
	if !sawData {
		t.Error("no SSE data chunks after the keep-alive")
	}
	if code := <-done; code != 200 {
		t.Errorf("occupying request: status %d", code)
	}
}

// --- queue semantics (M1) ----------------------------------------------------------

func TestQueueTimeout429(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 2*time.Second)
	defer f.Close()
	p := startProxy(t, singleCfgQ(f, "hold", "300ms", 4))

	done := make(chan int, 1)
	postAsync(p, chatBody("qwen-pool"), done) // occupies the slot for ~2s
	time.Sleep(150 * time.Millisecond)

	start := time.Now()
	resp, data := post(t, p, "qwen-pool")
	elapsed := time.Since(start)

	if resp.StatusCode != 429 {
		t.Fatalf("status %d, want 429 after queue timeout", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Error("missing Retry-After header on 429")
	}
	if !strings.Contains(string(data), "queue_timeout") {
		t.Errorf("error body should name queue_timeout: %s", data)
	}
	if elapsed > 1500*time.Millisecond {
		t.Errorf("waited %v; queue max_wait is 300ms", elapsed)
	}
	if code := <-done; code != 200 {
		t.Errorf("occupying request: status %d", code)
	}
}

func TestQueueRejectMode(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 1*time.Second)
	defer f.Close()
	p := startProxy(t, singleCfgQ(f, "reject", "30s", 4))

	done := make(chan int, 1)
	postAsync(p, chatBody("qwen-pool"), done)
	time.Sleep(150 * time.Millisecond)

	start := time.Now()
	resp, data := post(t, p, "qwen-pool")
	elapsed := time.Since(start)

	if resp.StatusCode != 429 {
		t.Fatalf("status %d, want 429 (reject mode)", resp.StatusCode)
	}
	if elapsed > 500*time.Millisecond {
		t.Errorf("reject mode should be immediate; took %v", elapsed)
	}
	if !strings.Contains(string(data), "no_capacity") {
		t.Errorf("error body should name no_capacity: %s", data)
	}
	if code := <-done; code != 200 {
		t.Errorf("occupying request: status %d", code)
	}
}

func TestQueueDepthCap(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 1*time.Second)
	defer f.Close()
	p := startProxy(t, singleCfgQ(f, "hold", "3s", 1))

	done1 := make(chan int, 1)
	postAsync(p, chatBody("qwen-pool"), done1) // occupies the slot
	time.Sleep(150 * time.Millisecond)
	done2 := make(chan int, 1)
	postAsync(p, chatBody("qwen-pool"), done2) // enqueues; depth hits the cap of 1
	time.Sleep(150 * time.Millisecond)

	resp, data := post(t, p, "qwen-pool") // queue full → immediate 429
	if resp.StatusCode != 429 {
		t.Fatalf("status %d, want 429 queue_full", resp.StatusCode)
	}
	if !strings.Contains(string(data), "queue_full") {
		t.Errorf("error body should name queue_full: %s", data)
	}
	if code := <-done2; code != 200 {
		t.Errorf("queued request: status %d, want 200 once the slot frees", code)
	}
	if code := <-done1; code != 200 {
		t.Errorf("occupying request: status %d", code)
	}
}

func TestQueueFIFO(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 250*time.Millisecond)
	defer f.Close()
	p := startProxy(t, singleCfgQ(f, "hold", "5s", 4))

	names := []string{"r1", "r2", "r3"}
	statuses := make([]int, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func(i int, name string) {
			defer wg.Done()
			resp, err := http.Post(p.srv.URL+"/v1/chat/completions", "application/json",
				strings.NewReader(chatBodyContent("qwen-pool", name)))
			if err != nil {
				statuses[i] = -1
				return
			}
			defer resp.Body.Close()
			io.Copy(io.Discard, resp.Body)
			statuses[i] = resp.StatusCode
		}(i, name)
		time.Sleep(40 * time.Millisecond) // stagger so enqueue order is unambiguous
	}
	wg.Wait()

	for i, c := range statuses {
		if c != 200 {
			t.Errorf("request %d (%s): status %d", i, names[i], c)
		}
	}
	reqs := f.Requests()
	if len(reqs) != 3 {
		t.Fatalf("backend saw %d requests, want 3", len(reqs))
	}
	for i, want := range names {
		if reqs[i].Content != want {
			t.Errorf("service order = %v, want FIFO %v", []string{reqs[0].Content, reqs[1].Content, reqs[2].Content}, names)
			break
		}
	}
}

// --- affinity (M1) ------------------------------------------------------------------

func TestAffinitySticky(t *testing.T) {
	f1 := fakebackend.New("fast", testModel, 1, 500*time.Millisecond)
	defer f1.Close()
	f2 := fakebackend.New("bulk", testModel, 1, 20*time.Millisecond)
	defer f2.Close()
	p := startProxy(t, fleetCfgA(f1, f2))

	// Turn 1: no affinity yet → config order picks fast; mapping recorded.
	done := make(chan int, 1)
	postAsync(p, turnBody("qwen-pool"), done)
	time.Sleep(150 * time.Millisecond)

	// Turn 2 (same fingerprint): fast is busy → overflow to bulk.
	resp2, _ := postRaw(t, p, turnBody("qwen-pool", "U2"))
	if got := resp2.Header.Get("X-Harp-Backend"); got != "qwen-pool/bulk" {
		t.Errorf("turn 2 routed to %q, want bulk (fast busy)", got)
	}
	if code := <-done; code != 200 {
		t.Fatalf("turn 1: status %d", code)
	}
	time.Sleep(50 * time.Millisecond)

	// Turn 3: fast is free again → affinity pulls the conversation back.
	resp3, _ := postRaw(t, p, turnBody("qwen-pool", "U2", "U3"))
	if got := resp3.Header.Get("X-Harp-Backend"); got != "qwen-pool/fast" {
		t.Errorf("turn 3 routed to %q, want fast (affinity hit)", got)
	}

	_, data := get(t, p, "/status")
	var st struct {
		Affinity struct {
			Hits      float64 `json:"hits"`
			Overflows float64 `json:"overflows"`
		} `json:"affinity"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if st.Affinity.Hits < 1 {
		t.Errorf("affinity hits = %v, want >= 1", st.Affinity.Hits)
	}
	if st.Affinity.Overflows < 1 {
		t.Errorf("affinity overflows = %v, want >= 1", st.Affinity.Overflows)
	}
}

func TestSessionIDSticky(t *testing.T) {
	f1 := fakebackend.New("fast", testModel, 1, 500*time.Millisecond)
	defer f1.Close()
	f2 := fakebackend.New("bulk", testModel, 1, 20*time.Millisecond)
	defer f2.Close()
	p := startProxy(t, fleetCfgA(f1, f2))
	hdrs := map[string]string{"X-Session-Id": "sess-1"}

	done := make(chan int, 1)
	postHeadersAsync(p, chatBody("qwen-pool"), hdrs, done)
	time.Sleep(150 * time.Millisecond)

	resp2, _ := postHeaders(t, p, chatBody("qwen-pool"), hdrs)
	if got := resp2.Header.Get("X-Harp-Backend"); got != "qwen-pool/bulk" {
		t.Errorf("same session while fast busy: routed to %q, want bulk", got)
	}
	if code := <-done; code != 200 {
		t.Fatalf("first request: status %d", code)
	}
	time.Sleep(50 * time.Millisecond)

	resp3, _ := postHeaders(t, p, chatBody("qwen-pool"), hdrs)
	if got := resp3.Header.Get("X-Harp-Backend"); got != "qwen-pool/fast" {
		t.Errorf("same session after free: routed to %q, want fast", got)
	}
}

// --- translation / echo -------------------------------------------------------

func TestModelRewrite(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 0)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	resp, data := post(t, p, "qwen-pool")
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if out["model"] != "qwen-pool" {
		t.Errorf("response model = %v, want the requested name qwen-pool", out["model"])
	}
	reqs := f.Requests()
	if len(reqs) != 1 {
		t.Fatalf("backend saw %d requests, want 1", len(reqs))
	}
	if reqs[0].Model != testModel {
		t.Errorf("forwarded model = %q, want canonical %q", reqs[0].Model, testModel)
	}
}

// --- operational endpoints ------------------------------------------------------

func TestStatusEndpoint(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 0)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	resp, data := get(t, p, "/status")
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var st struct {
		Backends []map[string]any `json:"backends"`
		Pools    map[string]struct {
			Nodes []map[string]any `json:"nodes"`
		} `json:"pools"`
		Queue    map[string]any `json:"queue"`
		Affinity map[string]any `json:"affinity"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if len(st.Backends) != 1 {
		t.Fatalf("backends in status: %d, want 1", len(st.Backends))
	}
	if st.Backends[0]["capacity"] != float64(1) {
		t.Errorf("capacity = %v, want 1", st.Backends[0]["capacity"])
	}
	// Backends are identified as pool/node.
	if st.Backends[0]["id"] != "qwen-pool/only" {
		t.Errorf("backend id = %v, want qwen-pool/only", st.Backends[0]["id"])
	}
	if _, ok := st.Pools["qwen-pool"]; !ok {
		t.Errorf("status pools missing qwen-pool: %v", st.Pools)
	}
	if nodes := st.Pools["qwen-pool"].Nodes; len(nodes) != 1 || nodes[0]["id"] != "qwen-pool/only" || nodes[0]["state"] != "up" {
		t.Errorf("status pool nodes = %v, want one up qwen-pool/only", st.Pools["qwen-pool"].Nodes)
	}
	if _, ok := st.Queue["depth"]; !ok {
		t.Errorf("status queue missing depth: %v", st.Queue)
	}
	if _, ok := st.Affinity["enabled"]; !ok {
		t.Errorf("status missing affinity block: %v", st.Affinity)
	}
	// The aliases key is gone with the alias machinery.
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	if _, ok := raw["aliases"]; ok {
		t.Error("/status must not report aliases anymore")
	}

	resp, _ = get(t, p, "/health")
	if resp.StatusCode != 200 {
		t.Errorf("health status %d", resp.StatusCode)
	}
}

func TestCircuitOpenBackendSkipped(t *testing.T) {
	f := fakebackend.New("alive", testModel, 1, 0)
	defer f.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: qwen-pool
    nodes:
      - name: dead
        model: "%s"
        base_urls: ["http://127.0.0.1:1/v1"]
        max_concurrency: 1
        weight: 175
      - name: alive
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
`, testModel, testModel, f.BaseURL())
	p := startProxy(t, cfg)

	// Requests 1–3 each fail over from dead (sorted first, equal load) to
	// alive; the third dead-side failure trips the passive breaker.
	for i := 1; i <= 3; i++ {
		resp, _ := post(t, p, "qwen-pool")
		if resp.StatusCode != 200 {
			t.Errorf("request %d: status %d, want 200 (failover)", i, resp.StatusCode)
		}
		if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/alive" {
			t.Errorf("request %d routed to %q, want alive", i, got)
		}
	}
	// The dead backend is now circuit-open: request 4 skips it entirely.
	resp, _ := post(t, p, "qwen-pool")
	if resp.StatusCode != 200 {
		t.Fatalf("request 4: status %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Harp-Backend"); got != "qwen-pool/alive" {
		t.Errorf("request 4 routed to %q, want alive", got)
	}
	if f.RequestCount() != 4 {
		t.Errorf("alive backend saw %d requests, want 4", f.RequestCount())
	}

	_, data := get(t, p, "/status")
	var st struct {
		Backends []map[string]any `json:"backends"`
	}
	json.Unmarshal(data, &st)
	for _, b := range st.Backends {
		if b["id"] == "qwen-pool/dead" && b["state"] != "open" {
			t.Errorf("dead backend state = %v, want open", b["state"])
		}
	}
}

func TestAPIKeyOptional(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 0)
	defer f.Close()
	cfg := fmt.Sprintf(`
api_key: "secret"
pools:
  - name: qwen-pool
    nodes:
      - name: only
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
`, testModel, f.BaseURL())
	p := startProxy(t, cfg)

	do := func(auth string) int {
		req, _ := http.NewRequest(http.MethodPost, p.srv.URL+"/v1/chat/completions",
			strings.NewReader(chatBody("qwen-pool")))
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("request: %v", err)
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}

	if code := do(""); code != 401 {
		t.Errorf("no key: status %d, want 401", code)
	}
	if code := do("Bearer wrong"); code != 401 {
		t.Errorf("wrong key: status %d, want 401", code)
	}
	if code := do("Bearer secret"); code != 200 {
		t.Errorf("right key: status %d, want 200", code)
	}
	resp, _ := get(t, p, "/health")
	if resp.StatusCode != 200 {
		t.Errorf("health must stay open: status %d", resp.StatusCode)
	}
}
