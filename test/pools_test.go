// Tests for the pools-only routing model (DESIGN §4/§5.1/§6.2/§9,
// PROPOSAL-pools-routing.md): pool-names-only resolution, heterogeneous
// pools (nodes serving different models), and duplicated nodes running as
// independent backends.
package test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"harp/test/fakebackend"
)

// TestCanonicalModelIdDoesNotResolve: the pool name is the only routable
// string. A request naming a node's canonical model id — even one the fleet
// actually serves — gets 404 model_not_found and never reaches a backend.
func TestCanonicalModelIdDoesNotResolve(t *testing.T) {
	f := fakebackend.New("only", testModel, 1, 0)
	defer f.Close()
	p := startProxy(t, singleCfg(f))

	resp, data := post(t, p, testModel)
	if resp.StatusCode != 404 {
		t.Fatalf("canonical model id: status %d (%s), want 404 model_not_found", resp.StatusCode, data)
	}
	body := string(data)
	if !strings.Contains(body, "model_not_found") {
		t.Errorf("error body should name model_not_found: %s", body)
	}
	// Info-leak hardening (2026-12-19 security audit): the error must not
	// enumerate the fleet's pool names.
	if strings.Contains(body, "qwen-pool") {
		t.Errorf("error body must not list pool names: %s", body)
	}
	if f.RequestCount() != 0 {
		t.Errorf("backend saw %d requests, want 0 (no resolution happened)", f.RequestCount())
	}
}

// TestHeterogeneousPoolServesEachNodesModel: a pool may group nodes serving
// different models. Each node's traffic carries that node's own model id on
// the wire, while responses echo the requested pool name.
func TestHeterogeneousPoolServesEachNodesModel(t *testing.T) {
	fa := fakebackend.New("draft-a", "model-alpha", 1, 250*time.Millisecond)
	defer fa.Close()
	fb := fakebackend.New("draft-b", "model-beta", 1, 250*time.Millisecond)
	defer fb.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: draft
    nodes:
      - name: draft-a
        model: model-alpha
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 1
      - name: draft-b
        model: model-beta
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 1
`, fa.BaseURL(), fb.BaseURL())
	p := startProxy(t, cfg)

	// Two concurrent requests, one slot per node: the first lands on
	// draft-a (config order), the second must overflow to draft-b.
	codes := concurrentPosts(p, 2, "draft")
	for i, c := range codes {
		if c != 200 {
			t.Errorf("request %d: status %d, want 200", i, c)
		}
	}
	if fa.RequestCount() != 1 || fb.RequestCount() != 1 {
		t.Fatalf("node split: draft-a=%d draft-b=%d, want 1/1", fa.RequestCount(), fb.RequestCount())
	}
	// Each node received its own model id on the wire — not the pool name,
	// not the other node's model.
	if raw := fa.LastRaw(); !strings.Contains(raw, `"model":"model-alpha"`) {
		t.Errorf("draft-a wire body missing its model id: %s", raw)
	}
	if raw := fb.LastRaw(); !strings.Contains(raw, `"model":"model-beta"`) {
		t.Errorf("draft-b wire body missing its model id: %s", raw)
	}

	// The response echoes the requested pool name, whatever the wire model.
	resp, data := post(t, p, "draft")
	if resp.StatusCode != 200 {
		t.Fatalf("follow-up: status %d (%s)", resp.StatusCode, data)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	if out["model"] != "draft" {
		t.Errorf("response model = %v, want the pool name draft", out["model"])
	}
}

// TestDuplicatedNodeIsIndependentBackends: the same physical node listed in
// two pools is two independent Backend instances — separate slot budgets,
// separate capacity, separate /status rows. Saturating one pool's copy must
// not queue the other pool's traffic.
func TestDuplicatedNodeIsIndependentBackends(t *testing.T) {
	f := fakebackend.New("shared", testModel, 4, 500*time.Millisecond)
	defer f.Close()
	cfg := fmt.Sprintf(`
pools:
  - name: alpha
    nodes:
      - name: shared
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
  - name: beta
    nodes:
      - name: shared
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 2
        weight: 100
`, testModel, f.BaseURL(), testModel, f.BaseURL())
	p := startProxy(t, cfg)

	// Occupy alpha/shared's only slot for ~500ms.
	done := make(chan int, 1)
	postAsync(p, chatBody("alpha"), done)
	time.Sleep(150 * time.Millisecond)

	// beta/shared has its own capacity: the request must not queue behind
	// alpha's saturated copy. Shared capacity would make beta wait for
	// alpha's slot (~500ms more) before serving.
	start := time.Now()
	resp, _ := post(t, p, "beta")
	elapsed := time.Since(start)
	if resp.StatusCode != 200 {
		t.Fatalf("beta request: status %d, want 200", resp.StatusCode)
	}
	resp.Body.Close()
	if elapsed > 800*time.Millisecond {
		t.Errorf("beta waited %v — capacity is not independent of alpha's copy", elapsed)
	}
	if code := <-done; code != 200 {
		t.Errorf("alpha request: status %d, want 200", code)
	}

	// /status shows the two copies as distinct backends with their own
	// capacities.
	_, data := get(t, p, "/status")
	var st struct {
		Backends []map[string]any `json:"backends"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		t.Fatal(err)
	}
	capBy := map[string]float64{}
	for _, b := range st.Backends {
		id, _ := b["id"].(string)
		c, _ := b["capacity"].(float64)
		capBy[id] = c
	}
	if capBy["alpha/shared"] != 1 || capBy["beta/shared"] != 2 {
		t.Errorf("status capacities: %v, want alpha/shared=1 beta/shared=2", capBy)
	}
	if f.RequestCount() != 2 {
		t.Errorf("shared backend saw %d requests, want 2 (one per pool)", f.RequestCount())
	}
}
