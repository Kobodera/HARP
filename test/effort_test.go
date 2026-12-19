package test

import (
	"fmt"
	"strings"
	"testing"

	"harp/test/fakebackend"
)

// effortCfg gives the fast node a one-node pool ("think-hard" — a former
// "special" is now just a pool with one node) whose node carries a forced
// high effort; the bulk node stays in qwen-pool with no effort
// (passthrough).
func effortCfg(f1, f2 *fakebackend.Fake) string {
	return fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  connect_timeout: 2s
pools:
  - name: think-hard
    nodes:
      - name: thinker
        model: "%s"
        effort: high
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
  - name: qwen-pool
    nodes:
      - name: worker
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 100
`, testModel, f1.BaseURL(), testModel, f2.BaseURL())
}

// TestForcedEffortOverridesCaller: a request to the one-node pool that asks
// for "low" must reach the backend as "high" — the node's fixed effort wins
// over the caller's selection.
func TestForcedEffortOverridesCaller(t *testing.T) {
	f1 := fakebackend.New("thinker", testModel, 1, 0)
	defer f1.Close()
	f2 := fakebackend.New("worker", testModel, 1, 0)
	defer f2.Close()
	p := startProxy(t, effortCfg(f1, f2))

	body := `{"model":"think-hard","messages":[{"role":"user","content":"ping"}],"max_tokens":16,"reasoning_effort":"low"}`
	resp, _ := postRaw(t, p, body)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	raw := f1.LastRaw()
	if !strings.Contains(raw, `"reasoning_effort":"high"`) {
		t.Errorf("backend did not receive forced effort high; body: %s", raw)
	}
	if strings.Contains(raw, `"reasoning_effort":"low"`) {
		t.Errorf("caller's effort leaked through; body: %s", raw)
	}
}

// TestForcedEffortInjectedWhenCallerOmits: no effort in the request at all —
// the pool's node still stamps its fixed value.
func TestForcedEffortInjectedWhenCallerOmits(t *testing.T) {
	f1 := fakebackend.New("thinker", testModel, 1, 0)
	defer f1.Close()
	f2 := fakebackend.New("worker", testModel, 1, 0)
	defer f2.Close()
	p := startProxy(t, effortCfg(f1, f2))

	resp, _ := postRaw(t, p, chatBody("think-hard"))
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if raw := f1.LastRaw(); !strings.Contains(raw, `"reasoning_effort":"high"`) {
		t.Errorf("forced effort not injected; body: %s", raw)
	}
}

// TestPoolEffortPassthrough: pool traffic without a forced effort keeps the
// caller's value untouched.
func TestPoolEffortPassthrough(t *testing.T) {
	f1 := fakebackend.New("thinker", testModel, 1, 0)
	defer f1.Close()
	f2 := fakebackend.New("worker", testModel, 1, 0)
	defer f2.Close()
	p := startProxy(t, effortCfg(f1, f2))

	body := `{"model":"qwen-pool","messages":[{"role":"user","content":"ping"}],"max_tokens":16,"reasoning_effort":"low"}`
	resp, _ := postRaw(t, p, body)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	raw := f2.LastRaw()
	if !strings.Contains(raw, `"reasoning_effort":"low"`) {
		t.Errorf("pool passthrough lost the caller's effort; body: %s", raw)
	}
}

// nodeEffortCfg builds the think-hard/qwen-pool fleet with the extra
// per-node lines (effort) supplied by the caller.
func nodeEffortCfg(f1, f2 *fakebackend.Fake, extra string) string {
	return fmt.Sprintf(`
listen: "127.0.0.1:0"
defaults:
  connect_timeout: 2s
pools:
  - name: think-hard
    nodes:
      - name: thinker
        model: "%s"
%s        base_urls: ["%s"]
        max_concurrency: 1
        weight: 175
  - name: qwen-pool
    nodes:
      - name: worker
        model: "%s"
        base_urls: ["%s"]
        max_concurrency: 1
        weight: 100
`, testModel, extra, f1.BaseURL(), testModel, f2.BaseURL())
}

// TestNodeEffortStampsWire: a node carrying effort stamps that
// reasoning_effort onto the wire for its pool's traffic, overriding the
// caller's.
func TestNodeEffortStampsWire(t *testing.T) {
	f1 := fakebackend.New("thinker", testModel, 1, 0)
	defer f1.Close()
	f2 := fakebackend.New("worker", testModel, 1, 0)
	defer f2.Close()
	p := startProxy(t, nodeEffortCfg(f1, f2, "        effort: medium\n"))

	body := `{"model":"think-hard","messages":[{"role":"user","content":"ping"}],"max_tokens":16,"reasoning_effort":"low"}`
	resp, _ := postRaw(t, p, body)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Harp-Backend"); got != "think-hard/thinker" {
		t.Errorf("routed to %q, want think-hard/thinker", got)
	}
	raw := f1.LastRaw()
	if !strings.Contains(raw, `"reasoning_effort":"medium"`) {
		t.Errorf("node effort medium not stamped; body: %s", raw)
	}
	if strings.Contains(raw, `"reasoning_effort":"low"`) {
		t.Errorf("caller's effort leaked through; body: %s", raw)
	}
}
