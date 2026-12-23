// Unit tests for the circuit breaker state machine and compat
// translation (DESIGN §7.2/§7.5/§8.1).
package backend

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

// newTestBackend builds a Backend with fast health settings; probes are
// driven manually via probeOnce (Interval is effectively unused).
func newTestBackend(t *testing.T, endpoints []string) *Backend {
	t.Helper()
	b, err := New(Params{
		ID:             "test",
		Endpoints:      endpoints,
		Model:          "m",
		MaxConcurrency: 2,
		DialTimeout:    time.Second,
		Health: HealthConfig{
			Interval:         time.Hour,
			Timeout:          time.Second,
			ProbeThreshold:   2,
			RequestThreshold: 3,
			Cooldown:         150 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBreakerCycle(t *testing.T) {
	// Toggleable health endpoint; block makes /health slow so the
	// half-open trial is observable while in flight.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var healthy, block atomic.Bool
	healthy.Store(true)
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if block.Load() {
			time.Sleep(250 * time.Millisecond)
		}
		if healthy.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	base := "http://" + ln.Addr().String() + "/v1"

	b := newTestBackend(t, []string{base})
	ctx := context.Background()

	// Healthy probe → stays up.
	b.probeOnce(ctx)
	if b.State() != CircuitUp || !b.Routable() {
		t.Fatalf("after healthy probe: state %v, want up", b.State())
	}

	// 503 health → probe failures; threshold 2 → opens on the second.
	healthy.Store(false)
	b.probeOnce(ctx)
	if b.State() != CircuitUp {
		t.Fatalf("after 1 failed probe: state %v, want up (threshold 2)", b.State())
	}
	b.probeOnce(ctx)
	if b.State() != CircuitOpen || b.Routable() {
		t.Fatalf("after 2 failed probes: state %v, want down", b.State())
	}

	// Cooldown elapses → the next probe is the half-open trial; a failed
	// trial re-opens with a fresh cooldown. Half-open is observable while
	// the trial is in flight.
	block.Store(true)
	time.Sleep(200 * time.Millisecond)
	done := make(chan struct{})
	go func() { b.probeOnce(ctx); close(done) }()
	time.Sleep(60 * time.Millisecond) // probe is blocked inside the handler
	if b.State() != CircuitHalfOpen {
		t.Fatalf("state during trial probe = %v, want testing", b.State())
	}
	<-done
	if b.State() != CircuitOpen {
		t.Fatalf("after failed trial: state %v, want down", b.State())
	}
	block.Store(false)

	// Recovery: cooldown elapses, healthy probe → closed, and the
	// recovery callback fires.
	recovered := make(chan struct{}, 4)
	b.SetOnRecovered(func() { recovered <- struct{}{} })
	healthy.Store(true)
	time.Sleep(200 * time.Millisecond)
	b.probeOnce(ctx)
	if b.State() != CircuitUp || !b.Routable() {
		t.Fatalf("after healthy trial: state %v, want up", b.State())
	}
	select {
	case <-recovered:
	case <-time.After(time.Second):
		t.Fatal("recovery callback never fired")
	}

	// Passive: transport failures count; threshold 3 → opens.
	b.MarkFinished("", ClassTransport, "x")
	b.MarkFinished("", ClassTransport, "x")
	if b.State() != CircuitUp {
		t.Fatalf("after 2 transport failures: state %v, want up", b.State())
	}
	b.MarkFinished("", ClassTransport, "x")
	if b.State() != CircuitOpen {
		t.Fatalf("after 3 transport failures: state %v, want down", b.State())
	}

	// ClassClient is neutral.
	b.MarkFinished("", ClassClient, "")
	if b.State() != CircuitOpen {
		t.Fatalf("client disconnect changed state: %v, want down", b.State())
	}

	// An in-flight success closes the circuit.
	b.MarkFinished("", ClassOK, "")
	if b.State() != CircuitUp {
		t.Fatalf("success didn't close circuit: %v, want up", b.State())
	}

	// ClassServer (5xx) counts toward opening — the M0 gap fix.
	b.MarkFinished("", ClassServer, "500")
	b.MarkFinished("", ClassServer, "500")
	if b.State() != CircuitUp {
		t.Fatalf("after 2 server failures: state %v, want up", b.State())
	}
	b.MarkFinished("", ClassServer, "500")
	if b.State() != CircuitOpen {
		t.Fatalf("after 3 server failures: state %v, want down", b.State())
	}
}

func TestInflightIDs(t *testing.T) {
	b, _ := New(Params{ID: "test", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 2})
	if ids := b.Stats().InflightIDs; len(ids) != 0 {
		t.Fatalf("fresh backend: inflight ids %v, want none", ids)
	}
	b.MarkStarted("req-a")
	b.MarkStarted("req-b")
	if ids := b.Stats().InflightIDs; len(ids) != 2 {
		t.Fatalf("after 2 MarkStarted: inflight ids %v, want 2", ids)
	}
	// An empty rid still holds a slot but is never listed.
	b.MarkStarted("")
	if b.Inflight() != 3 {
		t.Fatalf("Inflight() = %d, want 3", b.Inflight())
	}
	if got := b.Stats().InflightIDs; len(got) != 2 {
		t.Fatalf("empty-rid MarkStarted listed an id: %v, want still 2", got)
	}
	// Finishing removes only the named id.
	b.MarkFinished("req-a", ClassOK, "")
	if ids := b.Stats().InflightIDs; len(ids) != 1 || ids[0] != "req-b" {
		t.Fatalf("after MarkFinished(req-a): inflight ids %v, want [req-b]", ids)
	}
	// Stray and empty finishes don't disturb the list.
	b.MarkFinished("", ClassOK, "")
	b.MarkFinished("req-unknown", ClassOK, "")
	if got := b.Stats().InflightIDs; len(got) != 1 || got[0] != "req-b" {
		t.Fatalf("stray MarkFinished disturbed ids: %v, want [req-b]", got)
	}
	// Draining the last id empties the list.
	b.MarkFinished("req-b", ClassOK, "")
	if got := b.Stats().InflightIDs; len(got) != 0 {
		t.Fatalf("after drain: inflight ids %v, want none", got)
	}
}

func TestTranslate(t *testing.T) {
	noCompat, _ := New(Params{ID: "p", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 1})
	body := `{"model":"m","messages":[{"role":"developer","content":"hi"}],"max_completion_tokens":64,"reasoning_effort":"none","temperature":0.7}`

	// No compat → bytes unchanged.
	if got := noCompat.Translate([]byte(body)); string(got) != body {
		t.Errorf("no-compat changed body: %s", got)
	}

	// Field rename + role rewrite + thinking patch.
	f := false
	full, _ := New(Params{
		ID: "p2", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 1,
		Compat: Compat{
			MaxTokensField:        "max_tokens",
			SupportsDeveloperRole: &f,
			Thinking: map[string]any{
				"none": map[string]any{"chat_template_kwargs": map[string]any{"enable_thinking": false}},
			},
		},
	})
	out := full.Translate([]byte(body))
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatalf("translated body invalid: %v", err)
	}
	if _, ok := m["max_completion_tokens"]; ok {
		t.Error("max_completion_tokens not renamed away")
	}
	if m["max_tokens"] != float64(64) {
		t.Errorf("max_tokens = %v, want 64", m["max_tokens"])
	}
	msgs := m["messages"].([]any)
	if role := msgs[0].(map[string]any)["role"]; role != "system" {
		t.Errorf("role = %v, want system", role)
	}
	ctk, ok := m["chat_template_kwargs"].(map[string]any)
	if !ok || ctk["enable_thinking"] != false {
		t.Errorf("thinking patch not applied: %v", m["chat_template_kwargs"])
	}
	if m["temperature"] != 0.7 {
		t.Error("unrelated field lost")
	}
	if m["reasoning_effort"] != "none" {
		t.Error("reasoning_effort should pass through untouched")
	}

	// Unknown effort value → no patch applied.
	unk, _ := New(Params{
		ID: "p3", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 1,
		Compat: Compat{Thinking: map[string]any{"none": map[string]any{"x": 1}}},
	})
	out3 := unk.Translate([]byte(`{"model":"m","reasoning_effort":"high"}`))
	var m3 map[string]any
	json.Unmarshal(out3, &m3)
	if _, ok := m3["x"]; ok {
		t.Error("patch applied to unknown effort level")
	}

	// Deep merge preserves existing nested keys.
	merge, _ := New(Params{
		ID: "p4", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 1,
		Compat: Compat{Thinking: map[string]any{"none": map[string]any{"chat_template_kwargs": map[string]any{"enable_thinking": false}}}},
	})
	out4 := merge.Translate([]byte(`{"model":"m","reasoning_effort":"none","chat_template_kwargs":{"keep":true}}`))
	var m4 map[string]any
	json.Unmarshal(out4, &m4)
	ctk4 := m4["chat_template_kwargs"].(map[string]any)
	if ctk4["keep"] != true || ctk4["enable_thinking"] != false {
		t.Errorf("deep merge lost keys: %v", ctk4)
	}
}

// TestTranslateForceEffort: a node's forced effort (the `effort` field,
// carried as ForceEffort) stamps reasoning_effort onto every request,
// overriding whatever the caller sent; without it the caller's value
// passes through untouched.
func TestTranslateForceEffort(t *testing.T) {
	b, _ := New(Params{
		ID: "p5", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 1,
		ForceEffort: "high",
	})
	out := b.Translate([]byte(`{"model":"m","reasoning_effort":"low"}`))
	var m map[string]any
	json.Unmarshal(out, &m)
	if m["reasoning_effort"] != "high" {
		t.Errorf("forced effort = %v, want high", m["reasoning_effort"])
	}

	passthrough, _ := New(Params{
		ID: "p6", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 1,
	})
	out2 := passthrough.Translate([]byte(`{"model":"m","reasoning_effort":"low"}`))
	var m2 map[string]any
	json.Unmarshal(out2, &m2)
	if m2["reasoning_effort"] != "low" {
		t.Errorf("caller effort = %v, want low (passthrough)", m2["reasoning_effort"])
	}
}

// TestTranslatePoolDefaultEffort verifies the three-tier effort priority:
//  1. Node ForceEffort always wins
//  2. Caller's reasoning_effort used when no node override
//  3. Pool DefaultEffort fills in only when neither above applies
func TestTranslatePoolDefaultEffort(t *testing.T) {
	// Case 1: pool default + caller sends value → caller wins
	b1, _ := New(Params{
		ID: "pd1", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 1,
		DefaultEffort: "medium",
	})
	out1 := b1.Translate([]byte(`{"model":"m","reasoning_effort":"high"}`))
	var m1 map[string]any
	json.Unmarshal(out1, &m1)
	if m1["reasoning_effort"] != "high" {
		t.Errorf("pool default + caller: got %v, want high (caller wins over pool default)", m1["reasoning_effort"])
	}

	// Case 2: pool default + caller sends nothing → pool default applies
	out2 := b1.Translate([]byte(`{"model":"m"}`))
	var m2 map[string]any
	json.Unmarshal(out2, &m2)
	if m2["reasoning_effort"] != "medium" {
		t.Errorf("pool default + no caller: got %v, want medium (pool default fills in)", m2["reasoning_effort"])
	}

	// Case 3: node override + pool default + caller → node wins
	b3, _ := New(Params{
		ID: "pd3", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 1,
		ForceEffort:   "low",
		DefaultEffort: "medium",
	})
	out3 := b3.Translate([]byte(`{"model":"m","reasoning_effort":"high"}`))
	var m3 map[string]any
	json.Unmarshal(out3, &m3)
	if m3["reasoning_effort"] != "low" {
		t.Errorf("node override + pool default + caller: got %v, want low (node override wins)", m3["reasoning_effort"])
	}

	// Case 4: no pool default, no node override, caller sends nothing → passthrough (no field added)
	b4, _ := New(Params{
		ID: "pd4", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 1,
	})
	body4 := `{"model":"m"}`
	out4 := b4.Translate([]byte(body4))
	if string(out4) != body4 {
		t.Errorf("pure passthrough should be unchanged, got %s", out4)
	}
}

// TestAdoptSemaphore: the slot channel is shared across generations. A
// lease held by the retired instance must count against the replacement's
// capacity, and a release on one generation frees the slot for the other.
func TestAdoptSemaphore(t *testing.T) {
	b1, _ := New(Params{ID: "g1", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 2})
	b2, _ := New(Params{ID: "g2", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 2})
	b2.AdoptSemaphore(b1)

	if !b1.TryAcquire() || !b1.TryAcquire() {
		t.Fatal("gen-1 should take both slots of the shared channel")
	}
	if b2.TryAcquire() {
		t.Fatal("gen-2 acquired beyond the shared capacity (adoption broken)")
	}
	b1.Release() // retired generation frees a lease
	if !b2.TryAcquire() {
		t.Fatal("gen-2 should acquire once gen-1 releases")
	}
	b2.Release()
}
