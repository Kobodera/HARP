// Package backend models a single OpenAI-compatible inference node: its
// endpoint list, concurrency slots, circuit breaker with active health
// probes, per-backend compat translation, and request forwarding.
package backend

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Class describes how a forwarded request ended. It feeds the counters and
// the circuit breaker: transport and server failures count toward opening
// it; client disconnects are neutral.
type Class int

const (
	ClassOK        Class = iota
	ClassTransport       // dial/read failure: node unreachable or died mid-request
	ClassServer          // backend answered 5xx
	ClassClient          // client disconnected: the backend did nothing wrong
)

// CircuitState is one backend's breaker state (DESIGN §8.1).
type CircuitState int

const (
	CircuitUp       CircuitState = iota // serving traffic
	CircuitOpen                         // parked after failures; excluded from routing
	CircuitHalfOpen                     // cooldown elapsed; probes decide, traffic stays out
)

// String renders the state for /status. The labels are operator-facing:
// "down" is the parked-after-failures state (was "open"), "testing" is the
// brief half-open trial probe (was "half_open").
func (s CircuitState) String() string {
	switch s {
	case CircuitOpen:
		return "down"
	case CircuitHalfOpen:
		return "testing"
	default:
		return "up"
	}
}

// Compat declares per-backend request-shape corrections (DESIGN §7.2).
type Compat struct {
	// MaxTokensField is the output-cap field the backend reads:
	// "max_tokens" or "max_completion_tokens". Empty passes through.
	MaxTokensField string
	// SupportsDeveloperRole false rewrites developer→system roles.
	SupportsDeveloperRole *bool
	// Thinking maps a wire effort value (e.g. "none") to a request patch
	// deep-merged into the body (DESIGN §7.5). Absent/empty = passthrough.
	Thinking map[string]any
}

// HealthConfig controls the active probe loop and breaker thresholds.
type HealthConfig struct {
	Interval         time.Duration // probe cadence
	Timeout          time.Duration // per-probe timeout
	ProbeThreshold   int           // consecutive probe failures → open
	RequestThreshold int           // consecutive request failures → open
	Cooldown         time.Duration // open → half-open
}

// Params configures a Backend at construction.
type Params struct {
	ID             string
	Endpoints      []string
	APIKey         string
	Weight         float64
	Model          string // canonical model id sent on the wire to this node
	MaxConcurrency int
	DialTimeout    time.Duration
	HealthPath     string // explicit probe path (server-root relative); "" → derived
	Compat         Compat
	ForceEffort    string // node-level override: stamps reasoning_effort on every request; "" = use DefaultEffort or caller
	DefaultEffort  string // pool-level default: used when ForceEffort is empty and caller didn't send reasoning_effort; "" = passthrough
	Health         HealthConfig
	Log            *slog.Logger // optional; records circuit transitions
}

// Backend is one inference node with a fixed slot capacity.
type Backend struct {
	ID             string
	Endpoints      []string // normalized, dial order
	APIKey         string
	Weight         float64
	Model          string // canonical model id sent on the wire to this node
	MaxConcurrency int
	HealthPath     string
	ForceEffort    string // node-level override: stamps reasoning_effort on every request; "" = use DefaultEffort or caller
	DefaultEffort  string // pool-level default: used when ForceEffort is empty and caller didn't send reasoning_effort; "" = passthrough

	compat Compat
	health HealthConfig
	log    *slog.Logger

	dialTimeout time.Duration // kept for Clone (transport internals aren't readable back)

	sem    chan struct{}
	client *http.Client

	// probeTargets, when set, replaces the derived probe URL list (tests).
	probeTargets func() []string

	mu            sync.Mutex
	inflight      int
	inflightIDs   map[string]bool // request ids currently holding a slot (dashboard job list)
	requests      int64
	errors        int64
	reqFails      int
	probeFails    int
	state         CircuitState
	openedAt      time.Time
	lastProbe     string
	lastProbeAt   time.Time
	lastErr       string
	decodeEMA     float64      // rolling end-to-end tokens/s (includes prefill; DESIGN §10)
	decodePureEMA float64      // rolling pure-decode tokens/s (server-reported predicted_per_second)
	lastGood      atomic.Int32 // index of the endpoint that answered last (-1: none yet)

	onRecovered func() // called (outside mu) when the circuit closes

	probeMu   sync.Mutex
	probeCtx  context.Context    // live probe-loop context (set by StartProbes)
	probeStop context.CancelFunc // cancels it (StopProbes / reload retirement)
}

// New builds a Backend from validated params. Endpoints must be normalized.
func New(p Params) (*Backend, error) {
	if p.ID == "" {
		return nil, fmt.Errorf("backend: id is required")
	}
	if len(p.Endpoints) == 0 {
		return nil, fmt.Errorf("backend %q: at least one endpoint is required", p.ID)
	}
	if p.Model == "" {
		return nil, fmt.Errorf("backend %q: model is required", p.ID)
	}
	if p.MaxConcurrency < 1 {
		return nil, fmt.Errorf("backend %q: max_concurrency must be >= 1", p.ID)
	}
	if p.DialTimeout <= 0 {
		p.DialTimeout = 5 * time.Second
	}
	if p.Health.Interval <= 0 {
		p.Health.Interval = 15 * time.Second
	}
	if p.Health.Timeout <= 0 {
		p.Health.Timeout = 3 * time.Second
	}
	if p.Health.ProbeThreshold < 1 {
		p.Health.ProbeThreshold = 2
	}
	if p.Health.RequestThreshold < 1 {
		p.Health.RequestThreshold = 3
	}
	if p.Health.Cooldown <= 0 {
		p.Health.Cooldown = 30 * time.Second
	}
	b := &Backend{
		ID:             p.ID,
		Endpoints:      append([]string(nil), p.Endpoints...),
		APIKey:         p.APIKey,
		Weight:         p.Weight,
		Model:          p.Model,
		MaxConcurrency: p.MaxConcurrency,
		HealthPath:     p.HealthPath,
		ForceEffort:    p.ForceEffort,
		DefaultEffort:  p.DefaultEffort,
		compat:         p.Compat,
		health:         p.Health,
		log:            p.Log,
		dialTimeout:    p.DialTimeout,
		sem:            make(chan struct{}, p.MaxConcurrency),
		inflightIDs:    map[string]bool{},
	}
	b.lastGood.Store(-1)
	b.client = &http.Client{
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: p.DialTimeout}).DialContext,
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     90 * time.Second,
			// No ResponseHeaderTimeout or global timeout: prefill of long
			// agent prompts legitimately takes a while. Per-request deadlines
			// come from the client's context.
		},
	}
	return b, nil
}

// Serves reports whether the backend's node model is the given id.
func (b *Backend) Serves(model string) bool {
	return b.Model == model
}

// Compat returns the backend's compat translation (read-only view).
func (b *Backend) CompatSettings() Compat { return b.compat }

// HealthSettings returns the backend's probe/breaker configuration.
func (b *Backend) HealthSettings() HealthConfig { return b.health }

// Clone builds a new Backend with identical configuration but fresh runtime
// state: empty semaphore, zero counters, closed circuit, no decode history.
// Used when a node moves between pools — the new pool/node identity gets a
// clean slate while keeping the operator's configured settings. The clone
// shares no mutable state with the original; in-flight leases on the
// original finish against it untouched.
func (b *Backend) Clone(id string) (*Backend, error) {
	nb, err := New(Params{
		ID:             id,
		Endpoints:      append([]string(nil), b.Endpoints...),
		APIKey:         b.APIKey,
		Weight:         b.Weight,
		Model:          b.Model,
		MaxConcurrency: b.MaxConcurrency,
		DialTimeout:    b.dialTimeout,
		HealthPath:     b.HealthPath,
		Compat:         b.compat,
		ForceEffort:    b.ForceEffort,
		Health:         b.health,
		Log:            b.log,
	})
	if err != nil {
		return nil, fmt.Errorf("clone backend %q → %q: %w", b.ID, id, err)
	}
	return nb, nil
}

// TryAcquire takes a slot without blocking. False means all slots are busy.
func (b *Backend) TryAcquire() bool {
	select {
	case b.sem <- struct{}{}:
		return true
	default:
		return false
	}
}

// Acquire takes a slot, blocking until one frees or ctx is done.
func (b *Backend) Acquire(ctx context.Context) error {
	select {
	case b.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release gives a slot back. Must mirror a successful Acquire exactly once.
func (b *Backend) Release() { <-b.sem }

// AdoptSemaphore takes over the outgoing instance's slot channel so that
// requests already in flight on it and new requests on the replacement count
// against ONE max_concurrency. Only call when capacities are equal (the
// reload reuse path guarantees this via sameRouting). Safe in Go because
// sem is never closed and Backend has no Dispose: retired instances release
// into the shared channel until their leases drain, then the channel is GC'd.
func (b *Backend) AdoptSemaphore(ob *Backend) { b.sem = ob.sem }

// MarkStarted records that a request began using its slot. rid identifies the
// request for the dashboard's in-flight job list ("" = untracked).
func (b *Backend) MarkStarted(rid string) {
	b.mu.Lock()
	b.inflight++
	b.requests++
	if rid != "" {
		b.inflightIDs[rid] = true
	}
	b.mu.Unlock()
}

// MarkFinished records the outcome of a request. Transport and server
// failures count toward opening the circuit (DESIGN §8.1 passive); a
// success resets the streaks and closes a circuit an in-flight request
// outlived. Client disconnects (ClassClient) are neutral: they free the
// slot but are neither counted as errors nor fed to the breaker.
func (b *Backend) MarkFinished(rid string, class Class, errStr string) {
	b.mu.Lock()
	if b.inflight > 0 {
		b.inflight--
	}
	if rid != "" {
		delete(b.inflightIDs, rid)
	}
	if class == ClassClient {
		b.mu.Unlock()
		return
	}
	if class != ClassOK {
		b.errors++
	}
	prev := b.state
	switch class {
	case ClassTransport, ClassServer:
		b.reqFails++
		if b.state == CircuitUp && b.reqFails >= b.health.RequestThreshold {
			b.openLocked("passive: request failures")
		}
	case ClassOK:
		b.reqFails = 0
		b.probeFails = 0
		if b.state != CircuitUp {
			b.state = CircuitUp
			if b.log != nil {
				b.log.Info("circuit closed by successful request", "backend", b.ID)
			}
		}
	}
	if errStr != "" {
		b.lastErr = errStr
	}
	recovered := prev != CircuitUp && b.state == CircuitUp
	b.mu.Unlock()
	if recovered && b.onRecovered != nil {
		b.onRecovered()
	}
}

// openLocked parks the backend and resets both failure streaks.
func (b *Backend) openLocked(reason string) {
	b.state = CircuitOpen
	b.openedAt = time.Now()
	b.reqFails = 0
	b.probeFails = 0
	if b.log != nil {
		b.log.Warn("circuit open", "backend", b.ID, "reason", reason,
			"reopen_in", b.health.Cooldown.String())
	}
}

// Routable reports whether the backend may take traffic (circuit up).
func (b *Backend) Routable() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == CircuitUp
}

// State returns the current circuit state.
func (b *Backend) State() CircuitState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// OpenUntil returns when an open circuit becomes half-open (zero if up).
func (b *Backend) OpenUntil() time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == CircuitUp {
		return time.Time{}
	}
	return b.openedAt.Add(b.health.Cooldown)
}

// RecordDecode folds one completed generation's throughput into the
// backend's rolling decode estimate (DESIGN §10). tokens is the
// completion-token count from usage; secs is wall time from forward start
// to last byte (includes prefill — the best proxy-side approximation;
// true decode speed needs server-side timing). The first sample seeds the
// EMA; later samples move it 30% (~3 sample smoothing window).
func (b *Backend) RecordDecode(tokens int, secs float64) {
	if tokens <= 0 || secs <= 0 {
		return
	}
	tps := float64(tokens) / secs
	b.mu.Lock()
	if b.decodeEMA <= 0 {
		b.decodeEMA = tps
	} else {
		b.decodeEMA += 0.3 * (tps - b.decodeEMA)
	}
	b.mu.Unlock()
}

// RecordDecodePure folds a server-reported pure-decode throughput sample
// into the backend's rolling pure-decode estimate. tps is the value the
// inference server reported (e.g. llama.cpp's predicted_per_second), which
// excludes prefill and network overhead. Same EMA smoothing as RecordDecode.
func (b *Backend) RecordDecodePure(tps float64) {
	if tps <= 0 {
		return
	}
	b.mu.Lock()
	if b.decodePureEMA <= 0 {
		b.decodePureEMA = tps
	} else {
		b.decodePureEMA += 0.3 * (tps - b.decodePureEMA)
	}
	b.mu.Unlock()
}

// Inflight reports the current number of running requests (for logging).
func (b *Backend) Inflight() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inflight
}

// SetOnRecovered registers a callback fired (outside the backend lock)
// when the circuit closes — the scheduler uses it to hand freed capacity
// to queued waiters when a parked backend comes back.
func (b *Backend) SetOnRecovered(fn func()) {
	b.mu.Lock()
	b.onRecovered = fn
	b.mu.Unlock()
}

// StartProbes runs the active probe loop until ctx is done. The first
// probe fires immediately so startup learns the fleet's truth fast.
func (b *Backend) StartProbes(ctx context.Context) {
	pctx, cancel := context.WithCancel(ctx)
	b.probeMu.Lock()
	b.probeCtx = pctx
	b.probeStop = cancel
	b.probeMu.Unlock()
	go func() {
		b.probeOnce(pctx)
		t := time.NewTicker(b.health.Interval)
		defer t.Stop()
		for {
			select {
			case <-pctx.Done():
				return
			case <-t.C:
				b.probeOnce(pctx)
			}
		}
	}()
}

// StopProbes cancels the active probe loop (a config reload retiring this
// backend). Safe to call when probes were never started.
func (b *Backend) StopProbes() {
	b.probeMu.Lock()
	cancel := b.probeStop
	b.probeStop = nil
	b.probeCtx = nil
	b.probeMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// probeOnce runs one probe and applies the breaker transition (DESIGN
// §8.1): success closes an open/half-open circuit; a failed half-open
// probe re-opens; probe failures reaching the threshold open an up
// circuit. Cooldown expiry flips open → half-open before probing, so the
// probe itself is the half-open trial.
func (b *Backend) probeOnce(ctx context.Context) {
	b.mu.Lock()
	if b.state == CircuitOpen && time.Since(b.openedAt) >= b.health.Cooldown {
		b.state = CircuitHalfOpen
		if b.log != nil {
			b.log.Info("circuit half-open", "backend", b.ID)
		}
	}
	b.mu.Unlock()

	ok, note := b.probe(ctx)

	b.mu.Lock()
	b.lastProbe = note
	b.lastProbeAt = time.Now()
	recovered := false
	if ok {
		b.probeFails = 0
		if b.state != CircuitUp {
			b.state = CircuitUp
			recovered = true
			if b.log != nil {
				b.log.Info("circuit closed by probe", "backend", b.ID, "probe", note)
			}
		}
	} else {
		b.probeFails++
		switch b.state {
		case CircuitHalfOpen:
			b.openLocked("half-open probe failed")
		case CircuitUp:
			if b.probeFails >= b.health.ProbeThreshold {
				b.openLocked("active probes failing")
			}
		}
	}
	b.mu.Unlock()
	if recovered && b.onRecovered != nil {
		b.onRecovered()
	}
}

// probe checks backend health across every endpoint: the endpoint list is
// fallback paths to the same machine, so one healthy path means the
// backend is reachable (a WiFi-fallback pair must not open the circuit
// when only its Ethernet port is dark). Ladder per endpoint (DESIGN
// §8.1): declared health path, else /health, else /v1/models. A 2xx
// anywhere is up; a non-404 error status is down; if every endpoint only
// 404s, a TCP liveness dial decides; all-dial-fail is down.
func (b *Backend) probe(ctx context.Context) (bool, string) {
	var notes []string
	gotResponse := false
	for _, base := range b.orderedEndpoints() {
		for _, u := range b.targetsFor(base) {
			pctx, cancel := context.WithTimeout(ctx, b.health.Timeout)
			req, err := http.NewRequestWithContext(pctx, http.MethodGet, u, nil)
			if err != nil {
				cancel()
				notes = append(notes, fmt.Sprintf("GET %s: %v", u, err))
				continue
			}
			resp, err := b.client.Do(req)
			if err != nil {
				cancel()
				notes = append(notes, fmt.Sprintf("GET %s: %v", u, err))
				break // this endpoint unreachable; try the next path
			}
			code := resp.StatusCode
			resp.Body.Close()
			cancel()
			gotResponse = true
			notes = append(notes, fmt.Sprintf("GET %s -> %d", u, code))
			if code >= 200 && code < 300 {
				b.noteEndpointServed(base)
				return true, strings.Join(notes, "; ")
			}
			if code != http.StatusNotFound && code != http.StatusMethodNotAllowed {
				return false, strings.Join(notes, "; ") // answered, but unhealthy
			}
			// 404/405: no health surface here — try the next target.
		}
	}
	if gotResponse {
		// Endpoints answered (all 404/405): the host is alive; TCP
		// liveness decides (DESIGN §8.1 tier 3).
		if ok, note := b.tcpProbe(ctx); ok {
			return true, strings.Join(append(notes, note), "; ")
		}
		return false, strings.Join(notes, "; ")
	}
	return false, strings.Join(notes, "; ") // no endpoint reachable
}

// tcpProbe dials the endpoints in last-good order; the first successful
// connect decides (both addresses usually live on the same machine, so a
// dark NIC must not fail the liveness check alone).
func (b *Backend) tcpProbe(ctx context.Context) (bool, string) {
	d := net.Dialer{Timeout: b.health.Timeout}
	var lastErr error
	for _, base := range b.orderedEndpoints() {
		host := endpointHost(base)
		if host == "" {
			continue
		}
		conn, err := d.DialContext(ctx, "tcp", host)
		if err != nil {
			lastErr = err
			continue
		}
		conn.Close()
		return true, fmt.Sprintf("tcp %s: connect ok", host)
	}
	if lastErr != nil {
		return false, fmt.Sprintf("tcp: %v", lastErr)
	}
	return false, "tcp: no host"
}

// targetsFor returns the probe URLs for one endpoint base.
func (b *Backend) targetsFor(base string) []string {
	if b.probeTargets != nil {
		return b.probeTargets()
	}
	if b.HealthPath != "" {
		p := b.HealthPath
		if !strings.HasPrefix(p, "/") {
			p = "/" + p
		}
		return []string{serverRoot(base) + p}
	}
	return []string{serverRoot(base) + "/health", base + "/models"}
}

// Translate applies this backend's compat corrections (DESIGN §7.2) to a
// chat-completions body. It returns the original bytes when nothing
// applies; unknown fields always pass through untouched.
func (b *Backend) Translate(body []byte) []byte {
	if b.compat.MaxTokensField == "" && b.compat.SupportsDeveloperRole == nil && len(b.compat.Thinking) == 0 && b.ForceEffort == "" && b.DefaultEffort == "" {
		return body
	}
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return body
	}
	changed := false
	if f := b.compat.MaxTokensField; f != "" {
		from, to := "max_completion_tokens", "max_tokens"
		if f == "max_completion_tokens" {
			from, to = "max_tokens", "max_completion_tokens"
		}
		if v, ok := m[from]; ok {
			m[to] = v
			delete(m, from)
			changed = true
		}
	}
	if b.compat.SupportsDeveloperRole != nil && !*b.compat.SupportsDeveloperRole {
		if msgs, ok := m["messages"].([]any); ok {
			for _, raw := range msgs {
				if msg, ok := raw.(map[string]any); ok {
					if role, ok := msg["role"].(string); ok && role == "developer" {
						msg["role"] = "system"
						changed = true
					}
				}
			}
		}
	}
	// Effort priority (highest to lowest):
	//   1. Node-level ForceEffort — always overrides everything
	//   2. Caller's reasoning_effort — used when node has no forced effort
	//   3. Pool-level DefaultEffort — fills in when neither above applies
	// Applied before the Thinking map so the map translates the effective value.
	if b.ForceEffort != "" {
		m["reasoning_effort"] = b.ForceEffort
		changed = true
	} else if b.DefaultEffort != "" {
		if _, hasCaller := m["reasoning_effort"]; !hasCaller {
			m["reasoning_effort"] = b.DefaultEffort
			changed = true
		}
	}
	if len(b.compat.Thinking) > 0 {
		if effort, ok := m["reasoning_effort"].(string); ok {
			if patch, ok := b.compat.Thinking[effort].(map[string]any); ok {
				deepMerge(m, patch)
				changed = true
			}
			// An effort value the map doesn't know passes through untouched.
		}
	}
	if !changed {
		return body
	}
	out, err := json.Marshal(m)
	if err != nil {
		return body
	}
	return out
}

// deepMerge merges patch into dst recursively; patch values win.
func deepMerge(dst, patch map[string]any) {
	for k, v := range patch {
		if pm, ok := v.(map[string]any); ok {
			if dm, ok := dst[k].(map[string]any); ok {
				deepMerge(dm, pm)
				continue
			}
		}
		dst[k] = v
	}
}

// Stats is a snapshot for /status.
type Stats struct {
	ID            string
	Endpoints     []string
	Inflight      int
	Capacity      int
	Weight        float64
	Requests      int64
	Errors        int64
	Model         string
	State         CircuitState
	OpenUntil     time.Time
	ProbeFails    int
	ReqFails      int
	LastProbe     string
	LastProbeAt   time.Time
	LastErr       string
	LastEndpoint  string   // endpoint that answered last ("" = none yet)
	DecodeTPS     float64  // rolling end-to-end tokens/s (includes prefill; 0 = no samples yet)
	DecodePureTPS float64  // rolling pure-decode tokens/s (server-reported; 0 = no samples yet)
	InflightIDs   []string // request ids currently in flight (dashboard job list)
	MeasuredWt    float64  // MeasuredWeight() snapshot for status display
}

// Stats snapshots the backend's counters under its lock.
func (b *Backend) Stats() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Stats{
		ID:            b.ID,
		Endpoints:     append([]string(nil), b.Endpoints...),
		Inflight:      b.inflight,
		Capacity:      b.MaxConcurrency,
		Weight:        b.Weight,
		Requests:      b.requests,
		Errors:        b.errors,
		Model:         b.Model,
		State:         b.state,
		OpenUntil:     b.OpenUntilLocked(),
		ProbeFails:    b.probeFails,
		ReqFails:      b.reqFails,
		LastProbe:     b.lastProbe,
		LastProbeAt:   b.lastProbeAt,
		LastErr:       b.lastErr,
		LastEndpoint:  b.currentLastEndpoint(),
		DecodeTPS:     b.decodeEMA,
		DecodePureTPS: b.decodePureEMA,
		MeasuredWt:    b.measuredWeightLocked(),
		InflightIDs:   b.inflightIDSLocked(),
	}
}

// inflightIDSLocked copies the in-flight request ids to a slice (caller holds mu).
func (b *Backend) inflightIDSLocked() []string {
	ids := make([]string, 0, len(b.inflightIDs))
	for id := range b.inflightIDs {
		ids = append(ids, id)
	}
	return ids
}

// measuredWeightLocked is MeasuredWeight without locking (caller holds mu).
func (b *Backend) measuredWeightLocked() float64 {
	if b.decodeEMA > 0 {
		return b.decodeEMA
	}
	return b.Weight
}

// MeasuredWeight returns the live decode-speed estimate (tokens/s) as the
// routing weight. This is the EMA of actual observed throughput — what the
// node is doing *right now*. When no samples have been recorded yet, it falls
// back to the configured Weight so routing works from cold start. The
// configured weight serves as a prior; once real measurements arrive they
// take over naturally via the EMA.
func (b *Backend) MeasuredWeight() float64 {
	b.mu.Lock()
	ema := b.decodeEMA
	b.mu.Unlock()
	if ema > 0 {
		return ema
	}
	return b.Weight
}

// CompatFingerprint returns a stable string identifying the backend's
// compat translation (max-tokens field, developer-role support, thinking
// patches). The scheduler uses it to decide whether a reloaded node can keep
// its live instance: any wire-behavior change forces a rebuild.
func (b *Backend) CompatFingerprint() string {
	parts := []string{b.compat.MaxTokensField}
	if b.compat.SupportsDeveloperRole != nil {
		parts = append(parts, fmt.Sprintf("dev=%t", *b.compat.SupportsDeveloperRole))
	} else {
		parts = append(parts, "dev=<unset>")
	}
	if len(b.compat.Thinking) > 0 {
		// Map iteration order is unstable; sort the keys for determinism.
		keys := make([]string, 0, len(b.compat.Thinking))
		for k := range b.compat.Thinking {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var sb strings.Builder
		sb.WriteString("thinking{")
		for _, k := range keys {
			patch, _ := json.Marshal(b.compat.Thinking[k])
			fmt.Fprintf(&sb, "%s=%s;", k, patch)
		}
		sb.WriteString("}")
		parts = append(parts, sb.String())
	}
	return strings.Join(parts, "|")
}

// OpenUntilLocked is OpenUntil without re-locking (called under mu).
func (b *Backend) OpenUntilLocked() time.Time {
	if b.state == CircuitUp {
		return time.Time{}
	}
	return b.openedAt.Add(b.health.Cooldown)
}

// StateSnapshot carries a backend's live operational state across a config
// reload: circuit position, failure counters, the decode-t/s estimate, and
// endpoint stickiness. A reloaded backend whose pool/node identity is
// unchanged restores this so an open circuit or a warm t/s history survives
// the swap (the scheduler decides what counts as "unchanged").
type StateSnapshot struct {
	Inflight      int
	Requests      int64
	Errors        int64
	ReqFails      int
	ProbeFails    int
	State         CircuitState
	OpenedAt      time.Time
	LastProbe     string
	LastProbeAt   time.Time
	LastErr       string
	DecodeEMA     float64
	DecodePureEMA float64
	LastGood      int32 // endpoint index (-1: none yet)
}

// Snapshot captures the live state under the backend's lock.
func (b *Backend) Snapshot() StateSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return StateSnapshot{
		Inflight:      b.inflight,
		Requests:      b.requests,
		Errors:        b.errors,
		ReqFails:      b.reqFails,
		ProbeFails:    b.probeFails,
		State:         b.state,
		OpenedAt:      b.openedAt,
		LastProbe:     b.lastProbe,
		LastProbeAt:   b.lastProbeAt,
		LastErr:       b.lastErr,
		DecodeEMA:     b.decodeEMA,
		DecodePureEMA: b.decodePureEMA,
		LastGood:      b.lastGood.Load(),
	}
}

// RestoreState applies a snapshot taken from an older instance of the same
// pool/node. It must be called before the backend is published to traffic
// (single-goroutine handoff during reload); Inflight is deliberately not
// restored — the new instance starts with zero leases and its own semaphore.
func (b *Backend) RestoreState(s StateSnapshot) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.requests = s.Requests
	b.errors = s.Errors
	b.reqFails = s.ReqFails
	b.probeFails = s.ProbeFails
	b.state = s.State
	b.openedAt = s.OpenedAt
	b.lastProbe = s.LastProbe
	b.lastProbeAt = s.LastProbeAt
	b.lastErr = s.LastErr
	b.decodeEMA = s.DecodeEMA
	b.decodePureEMA = s.DecodePureEMA
	b.lastGood.Store(s.LastGood)
}

// ForwardChatCompletions POSTs body to the backend's /chat/completions,
// trying endpoints in order while failures are transport-level. The body
// is first translated for this backend's compat block (including the
// node's forced effort, if any). The caller must close the returned
// response body. ep names the endpoint that answered (for logging).
func (b *Backend) ForwardChatCompletions(ctx context.Context, body []byte) (resp *http.Response, ep string, err error) {
	body = b.Translate(body)
	var lastErr error
	for _, base := range b.orderedEndpoints() {
		u := base + "/chat/completions"
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
		if err != nil {
			return nil, "", fmt.Errorf("build request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		if b.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+b.APIKey)
		}
		resp, err := b.client.Do(req)
		if err != nil {
			// Transport-level failure: try the next endpoint before giving
			// up. The breaker hears about the backend once, via the caller's
			// MarkFinished — endpoint retries stay internal.
			lastErr = err
			continue
		}
		b.noteEndpointServed(base)
		return resp, base, nil
	}
	return nil, "", fmt.Errorf("all endpoints failed: %w", lastErr)
}

// orderedEndpoints returns the endpoints to try, with the last one that
// answered first. Dual-address nodes (Ethernet + WiFi on the same
// machine, only one NIC connected at a time) make this matter: after a
// NIC switch, traffic follows the address that last served instead of
// burning the connect timeout on a dark one. The probe loop re-discovers
// the active NIC within one interval even with no traffic.
func (b *Backend) orderedEndpoints() []string {
	lg := int(b.lastGood.Load())
	if lg < 0 || lg >= len(b.Endpoints) {
		return b.Endpoints
	}
	ordered := make([]string, 0, len(b.Endpoints))
	ordered = append(ordered, b.Endpoints[lg])
	for i, e := range b.Endpoints {
		if i != lg {
			ordered = append(ordered, e)
		}
	}
	return ordered
}

// noteEndpointServed records base as the last endpoint that answered.
func (b *Backend) noteEndpointServed(base string) {
	for i, e := range b.Endpoints {
		if e == base {
			b.lastGood.Store(int32(i))
			return
		}
	}
}

// currentLastEndpoint reports the endpoint that answered last ("" = none).
func (b *Backend) currentLastEndpoint() string {
	lg := int(b.lastGood.Load())
	if lg < 0 || lg >= len(b.Endpoints) {
		return ""
	}
	return b.Endpoints[lg]
}

// serverRoot strips the /v1 suffix a normalized base URL carries.
func serverRoot(base string) string {
	return strings.TrimSuffix(base, "/v1")
}

// endpointHost extracts scheme://host:port's host from a base URL.
func endpointHost(base string) string {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Host
}
