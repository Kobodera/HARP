// Package api exposes Harp's HTTP surface: the OpenAI-compatible
// inference endpoints (streaming and non-streaming) plus operational ones
// (/health, /status).
package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"harp/internal/backend"
	"harp/internal/config"
	"harp/internal/metrics"
	"harp/internal/ratelimit"
	"harp/internal/scheduler"
)

const maxBodyBytes = 32 << 20 // 32 MiB request cap

// chatProbe is the minimal view of a chat-completion request the proxy
// needs: routing fields plus enough conversation shape for affinity
// fingerprinting.
type chatProbe struct {
	Model    string `json:"model"`
	Stream   bool   `json:"stream"`
	Messages []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
	Tools []struct {
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	} `json:"tools"`
}

// Server wires config, scheduler, and logging into an HTTP handler.
type Server struct {
	cfg   *config.Config
	sched *scheduler.Scheduler
	log   *slog.Logger
	met   *metrics.Registry
	start time.Time

	// cfgPath is the on-disk config file (set via SetConfigPath); the admin
	// plane saves edits back to it. Empty when the server was built without
	// one (in-process tests).
	cfgPath string

	// dashboard, when set, is the read-only fleet UI mounted at /dashboard/
	// on the LAN-facing mux (SetDashboard).
	dashboard http.Handler

	// rateLimiter protects against abuse (per-IP token bucket).
	rateLimiter *ratelimit.Limiter

	// connSem limits concurrent connections to prevent resource exhaustion.
	connSem chan struct{}

	// mu guards cfg swaps during a reload: request handlers read s.cfg for
	// static settings (retry budget, queue mode) while an admin reload may
	// replace it.
	mu sync.RWMutex
}

// New builds an API server.
func New(cfg *config.Config, sched *scheduler.Scheduler, log *slog.Logger) *Server {
	s := &Server{cfg: cfg, sched: sched, log: log, start: time.Now()}

	// Rate limiter: flood-stop safety net, not a throttle. LAN clients are
	// trusted and legitimate agent fleets burst well above a few req/s; the
	// connection semaphore + bounded queue already provide backpressure.
	// These limits only catch pathological floods (runaway loops, abuse).
	s.rateLimiter = ratelimit.New(200.0, 400)

	// Connection semaphore: limit to 1000 concurrent connections.
	// This prevents resource exhaustion from too many simultaneous requests.
	s.connSem = make(chan struct{}, 1000)

	s.met = metrics.New()
	s.met.DeclareCounter("harp_requests_total",
		"Chat-completion requests by outcome, model, backend, and status.")
	s.met.DeclareHistogram("harp_request_duration_seconds",
		"End-to-end chat-request latency, queue wait included.",
		[]float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120})
	s.met.DeclareGauge("harp_backend_inflight", "Running requests per backend.")
	s.met.DeclareGauge("harp_backend_state",
		"Circuit state per backend (value 1; state via label).")
	s.met.DeclareGauge("harp_backend_open_until_timestamp_seconds",
		"When an open circuit becomes half-open; 0 when up.")
	s.met.DeclareCounter("harp_backend_errors_total",
		"Backend errors (transport + 5xx) per backend.")
	s.met.DeclareCounter("harp_backend_requests_total",
		"Requests started per backend.")
	s.met.DeclareGauge("harp_queue_depth", "Waiters currently queued.")
	s.met.DeclareGauge("harp_queue_oldest_wait_seconds",
		"Wait time of the oldest waiter.")
	s.met.DeclareCounter("harp_affinity_hits_total",
		"Affinity outcomes (result label).")
	s.met.DeclareGauge("harp_decode_tps",
		"Rolling decode tokens/s estimate per backend (0 = no samples yet).")
	s.met.DeclareGauge("harp_uptime_seconds", "Proxy uptime.")
	s.met.AddPull(s.metricSamples)
	return s
}

// SetConfigPath records the on-disk config file so the admin plane can save
// edits back to it. Call before serving.
func (s *Server) SetConfigPath(path string) { s.cfgPath = path }

// ConfigPath returns the recorded config file path ("" when unset).
func (s *Server) ConfigPath() string { return s.cfgPath }

// Cfg returns the current config under the read lock. Handlers use this for
// static settings that a reload may replace.
func (s *Server) Cfg() *config.Config {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
}

// SwapConfig replaces the server's config pointer after a successful
// scheduler reload, so /status and the handlers report the new settings.
func (s *Server) SwapConfig(cfg *config.Config) {
	s.mu.Lock()
	s.cfg = cfg
	s.mu.Unlock()
}

// Scheduler exposes the running scheduler to the admin plane (reload).
func (s *Server) Scheduler() *scheduler.Scheduler { return s.sched }

// metricSamples renders the pull-sampled gauges and Stats-backed totals
// at scrape time (DESIGN §10).
func (s *Server) metricSamples() []metrics.Sample {
	var out []metrics.Sample
	for _, b := range s.sched.Backends() {
		st := b.Stats()
		base := map[string]string{"backend": st.ID}
		out = append(out,
			metrics.Sample{Name: "harp_backend_inflight", Labels: base, Value: float64(st.Inflight)},
			metrics.Sample{Name: "harp_backend_state",
				Labels: map[string]string{"backend": st.ID, "state": st.State.String()}, Value: 1},
			metrics.Sample{Name: "harp_backend_open_until_timestamp_seconds", Labels: base, Value: openUntilEpoch(st.OpenUntil)},
			metrics.Sample{Name: "harp_backend_errors_total", Labels: base, Value: float64(st.Errors)},
			metrics.Sample{Name: "harp_backend_requests_total", Labels: base, Value: float64(st.Requests)},
			metrics.Sample{Name: "harp_decode_tps", Labels: base, Value: st.DecodeTPS},
		)
	}
	depth, oldest := s.sched.QueueStats()
	out = append(out,
		metrics.Sample{Name: "harp_queue_depth", Value: float64(depth)},
		metrics.Sample{Name: "harp_queue_oldest_wait_seconds", Value: oldest.Seconds()},
	)
	_, hits, misses, overflows := s.sched.AffinityStats()
	out = append(out,
		metrics.Sample{Name: "harp_affinity_hits_total", Labels: map[string]string{"result": "hit"}, Value: float64(hits)},
		metrics.Sample{Name: "harp_affinity_hits_total", Labels: map[string]string{"result": "miss"}, Value: float64(misses)},
		metrics.Sample{Name: "harp_affinity_hits_total", Labels: map[string]string{"result": "overflow"}, Value: float64(overflows)},
	)
	out = append(out, metrics.Sample{Name: "harp_uptime_seconds", Value: time.Since(s.start).Seconds()})
	return out
}

func openUntilEpoch(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UnixMilli()) / 1000
}

// StartProbes runs the active health probe loop for every backend until
// ctx is done (DESIGN §8.1). The process entrypoint calls this; in-process
// test harnesses opt in explicitly.
func (s *Server) StartProbes(ctx context.Context) {
	for _, b := range s.sched.Backends() {
		b.StartProbes(ctx)
	}
}

// Handler returns the proxy's root handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/models", s.handleModels)
	mux.HandleFunc("POST /v1/chat/completions", s.trackChat(s.handleChat))
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /status", s.handleStatus)
	// /api/status is the path the dashboard UI fetches. The admin plane
	// serves it on 8788; expose the same payload here so the read-only
	// dashboard mounted on this LAN port can load it too.
	mux.HandleFunc("GET /api/status", s.handleStatus)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	// Read-only fleet dashboard for LAN viewers (DESIGN goal 6). Editing
	// lives on the localhost-only admin plane, never here. Served at the
	// root so http://host:8787/ lands on it directly, and also under
	// /dashboard/ for existing bookmarks.
	if s.dashboard != nil {
		mux.Handle("GET /dashboard/", s.dashboard)
		mux.HandleFunc("GET /dashboard", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/dashboard/", http.StatusMovedPermanently)
		})
		// The "/" pattern is ServeMux's catch-all, so only the exact root
		// serves the dashboard; any other unmatched path (a mistyped API
		// call, say) still gets a clean 404 rather than the UI.
		mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/" {
				http.NotFound(w, r)
				return
			}
			s.dashboard.ServeHTTP(w, r)
		})
	}

	var h http.Handler = mux

	// Rate limiting: protect against abuse (per-IP token bucket).
	h = s.rateLimiter.Middleware(h)

	// Connection limiting: prevent resource exhaustion from too many simultaneous requests.
	h = s.withConnLimit(h)

	// Authentication: only apply if API key is configured.
	if s.Cfg().APIKey != "" {
		h = s.withAuth(h)
	}
	return h
}

// withConnLimit limits concurrent connections using a semaphore.
func (s *Server) withConnLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case s.connSem <- struct{}{}:
			// Acquired semaphore slot.
			defer func() { <-s.connSem }()
			next.ServeHTTP(w, r)
		case <-r.Context().Done():
			// Client disconnected while waiting for a slot.
			writeError(w, http.StatusServiceUnavailable, "server_busy", "too many concurrent requests")
		case <-time.After(5 * time.Second):
			// Timeout waiting for a slot.
			writeError(w, http.StatusServiceUnavailable, "server_busy", "too many concurrent requests")
		}
	})
}

// SetDashboard mounts the read-only dashboard handler on the LAN-facing
// mux (served under /dashboard/). The admin plane passes its embedded UI;
// when unset, no dashboard route exists (in-process tests).
func (s *Server) SetDashboard(h http.Handler) { s.dashboard = h }

// handleMetrics serves the Prometheus text exposition (DESIGN §10).
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	data := s.met.Render()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Write(data)
}

// chatMeta is filled by handleChat for the metrics middleware: the request
// body is consumed there, so labels travel through a shared pointer.
type chatMeta struct {
	Model  string
	Stream bool
}

type chatMetaKey struct{}

// trackChat wraps the chat handler with the §10 metrics: duration
// histogram and request counter labelled by model, backend, stream flag,
// outcome, and HTTP status.
func (s *Server) trackChat(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		meta := &chatMeta{}
		r = r.WithContext(context.WithValue(r.Context(), chatMetaKey{}, meta))
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next(rec, r)

		outcome := "ok"
		if r.Context().Err() != nil {
			outcome = "cancelled"
		} else if rec.status < 200 || rec.status >= 300 {
			outcome = "error"
		}
		backendID := rec.Header().Get("X-Harp-Backend")
		if backendID == "" {
			backendID = "-"
		}
		model := meta.Model
		if model == "" {
			model = "-"
		}
		stream := strconv.FormatBool(meta.Stream)
		s.met.Inc("harp_requests_total", map[string]string{
			"backend": backendID,
			"model":   model,
			"stream":  stream,
			"outcome": outcome,
			"status":  strconv.Itoa(rec.status),
		})
		s.met.Observe("harp_request_duration_seconds",
			map[string]string{"backend": backendID, "model": model, "stream": stream},
			time.Since(start).Seconds())
	}
}

// statusRecorder captures the response status for metrics. Unwrap and
// Flush keep SSE flushing and ResponseController working through it.
type statusRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if !r.wrote {
		r.status = code
		r.wrote = true
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if !r.wrote {
		r.status = http.StatusOK
		r.wrote = true
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Flush() { http.NewResponseController(r.ResponseWriter).Flush() }

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (s *Server) withAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			next.ServeHTTP(w, r)
			return
		}

		// If no API key is configured, allow all requests (LAN-only mode).
		apiKey := s.Cfg().APIKey
		if apiKey == "" {
			next.ServeHTTP(w, r)
			return
		}

		// Extract Bearer token from Authorization header.
		authHeader := r.Header.Get("Authorization")
		const bearerPrefix = "Bearer "
		if !strings.HasPrefix(authHeader, bearerPrefix) {
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid API key")
			return
		}

		providedKey := authHeader[len(bearerPrefix):]

		// Use constant-time comparison to prevent timing attacks.
		if subtle.ConstantTimeCompare([]byte(providedKey), []byte(apiKey)) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid API key")
			return
		}

		next.ServeHTTP(w, r)
	})
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"message": message, "type": "proxy_error", "code": code},
	})
}

func requestID() string {
	// Use 8 bytes (64 bits) of entropy for better uniqueness.
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	models := s.sched.AvailableModels()
	data := make([]map[string]any, 0, len(models))
	for _, m := range models {
		display := m.DisplayName
		if display == "" {
			display = m.Name
		}
		data = append(data, map[string]any{
			"id":           m.Name,
			"object":       "model",
			"owned_by":     "harp",
			"display_name": display,
		})
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	io.WriteString(w, "ok")
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	rid := requestID()
	w.Header().Set("X-Harp-Request-Id", rid)

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_body", "request body unreadable or exceeds 32 MiB")
		return
	}
	var probe chatProbe
	if err := json.Unmarshal(body, &probe); err != nil {
		// Don't expose internal JSON structure details in error messages.
		writeError(w, http.StatusBadRequest, "invalid_json", "request body is not valid JSON")
		return
	}
	if meta, ok := r.Context().Value(chatMetaKey{}).(*chatMeta); ok {
		meta.Model = probe.Model
		meta.Stream = probe.Stream
	}
	route, err := s.sched.Resolve(probe.Model)
	if err != nil {
		// Don't leak available models list - just say the model wasn't found.
		writeError(w, http.StatusNotFound, "model_not_found",
			fmt.Sprintf("model %q not found", probe.Model))
		return
	}
	if len(route.Candidates) == 0 {
		// An empty pool (created via the admin plane, nodes not added yet)
		// has nothing to route to: fail fast instead of queueing until the
		// wait timeout.
		writeError(w, http.StatusServiceUnavailable, "pool_empty",
			fmt.Sprintf("pool %q has no nodes configured yet", probe.Model))
		return
	}
	if len(route.Candidates) == 1 && !route.Candidates[0].Routable() {
		// A single-node pool has no failover target: a parked node surfaces
		// the error immediately instead of burning a dial timeout
		// (DESIGN §6.2/§8.2 — the old pinned-request fast path).
		s.log.Warn("request rejected: circuit open", "request_id", rid,
			"model", probe.Model, "backend", route.Candidates[0].ID)
		writeError(w, http.StatusServiceUnavailable, "circuit_open",
			fmt.Sprintf("backend %q is circuit-open (parked after failures)", route.Candidates[0].ID))
		return
	}

	opts := scheduler.AcquireOpts{AffinityKey: s.affinityKey(r, &probe), RequestID: rid}

	if probe.Stream {
		s.serveStream(w, r, rid, route, body, &probe, opts)
		return
	}

	leased, err := s.sched.Acquire(r.Context(), route, opts)
	if err != nil {
		s.acquireFailed(w, r, rid, probe.Model, err)
		return
	}
	s.forwardJSON(w, r, rid, route, leased, body, &probe, opts)
}

// acquireFailed maps an Acquire error to the right HTTP response.
func (s *Server) acquireFailed(w http.ResponseWriter, r *http.Request, rid, model string, err error) {
	var qe *scheduler.QueueError
	if errors.As(err, &qe) {
		status := qe.HTTPStatus()
		if status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", strconv.Itoa(retrySeconds(qe.RetryAfter)))
		}
		s.log.Warn("request refused", "request_id", rid, "model", model, "code", qe.Code, "status", status)
		writeError(w, status, qe.Code, qe.Msg)
		return
	}
	if r.Context().Err() != nil {
		s.log.Warn("client gone before slot acquired", "request_id", rid, "model", model, "err", err)
		return // nothing left to write to
	}
	writeError(w, http.StatusServiceUnavailable, "no_capacity", err.Error())
}

func retrySeconds(d time.Duration) int {
	secs := int(math.Ceil(d.Seconds()))
	if secs < 1 {
		return 1
	}
	return secs
}

// isRetryableStatus reports whether a pre-body backend status deserves a
// failover attempt (DESIGN §8.2): 5xx and 408. 429 and other 4xx surface.
func isRetryableStatus(code int) bool {
	return code >= http.StatusInternalServerError || code == http.StatusRequestTimeout
}

// failoverNext leases a different backend for the next attempt, when
// attempts remain (DESIGN §8.2). Every route is a pool, so the configured
// retry budget applies uniformly; a single-candidate pool naturally never
// fails over — TryAcquireNext finds no new candidate once the only backend
// is in `tried`.
func (s *Server) failoverNext(route *scheduler.Route, opts scheduler.AcquireOpts, tried map[string]bool, attempt, maxAttempts int) (*scheduler.Leased, bool) {
	if attempt >= maxAttempts {
		return nil, false
	}
	return s.sched.TryAcquireNext(route, opts, tried)
}

// recordDecode folds usage.completion_tokens and wall time into the
// backend's rolling decode estimate (DESIGN §10) and returns the token
// count (0 when usage is absent).
func (s *Server) recordDecode(b *backend.Backend, body []byte, secs float64) int {
	var m struct {
		Usage struct {
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
		Timings struct {
			PredictedPerSecond float64 `json:"predicted_per_second"`
		} `json:"timings"`
	}
	tokens := 0
	if json.Unmarshal(body, &m) == nil {
		tokens = m.Usage.CompletionTokens
		if tokens > 0 {
			b.RecordDecode(tokens, secs)
		}
		// Record pure decode speed if the server reported it (llama.cpp).
		if m.Timings.PredictedPerSecond > 0 {
			b.RecordDecodePure(m.Timings.PredictedPerSecond)
		}
	}
	return tokens
}

// tpsOf converts a token count over a duration to tokens/s (0 when
// either side is unavailable).
func tpsOf(tokens int, secs float64) float64 {
	if tokens <= 0 || secs <= 0 {
		return 0
	}
	return float64(tokens) / secs
}

// outcomeClass classifies a transport-level failure: if the client
// disconnected, the backend is not at fault, so the outcome becomes
// ClassClient (no error count, no degradation-gate impact).
func outcomeClass(r *http.Request, fallback backend.Class) backend.Class {
	if r.Context().Err() != nil {
		return backend.ClassClient
	}
	return fallback
}

// forwardJSON handles a non-streaming request end to end. Requests may
// fail over to another backend of the pool on failures before any response
// byte reaches the client (DESIGN §8.2); a single-node pool has no
// failover target and surfaces its error.
func (s *Server) forwardJSON(w http.ResponseWriter, r *http.Request, rid string, route *scheduler.Route, leased *scheduler.Leased, body []byte, probe *chatProbe, opts scheduler.AcquireOpts) {
	maxAttempts := s.Cfg().RetryMaxAttempts()
	tried := map[string]bool{}
	for attempt := 1; ; attempt++ {
		bid := leased.B.ID
		// Pools may mix models: the outbound model comes from the selected
		// backend, rebuilt after every (re)lease — including after failover.
		fwd := buildForwardBody(body, leased.B.Model, probe.Stream)
		fwdStart := time.Now()
		resp, ep, ferr := leased.B.ForwardChatCompletions(r.Context(), fwd)
		if ferr != nil {
			leased.Rel(outcomeClass(r, backend.ClassTransport), ferr.Error())
			tried[bid] = true
			s.log.Error("backend forward failed", "request_id", rid, "model", probe.Model,
				"backend", bid, "err", ferr, "attempt", attempt)
			if next, ok := s.failoverNext(route, opts, tried, attempt, maxAttempts); ok {
				s.log.Warn("failing over before response", "request_id", rid,
					"from", bid, "to", next.B.ID, "attempt", attempt)
				leased = next
				continue
			}
			if r.Context().Err() != nil {
				return // client gone; nothing left to write to
			}
			writeError(w, http.StatusBadGateway, "backend_unavailable",
				fmt.Sprintf("backend %q: %v", bid, ferr))
			return
		}
		if isRetryableStatus(resp.StatusCode) {
			// 5xx/408 before any response byte: failover candidate.
			data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			leased.Rel(backend.ClassServer, resp.Status)
			tried[bid] = true
			s.log.Warn("backend error before response", "request_id", rid,
				"backend", bid, "status", resp.StatusCode, "attempt", attempt)
			if next, ok := s.failoverNext(route, opts, tried, attempt, maxAttempts); ok {
				leased = next
				continue
			}
			// Attempts exhausted (or no failover target left): surface the
			// backend's error.
			w.Header().Set("Content-Type", headerOr(resp.Header.Get("Content-Type"), "application/json"))
			w.Header().Set("X-Harp-Backend", bid)
			w.WriteHeader(resp.StatusCode)
			w.Write(data)
			s.log.Info("chat completion (error relayed)",
				"request_id", rid, "model", probe.Model, "wire_model", leased.B.Model,
				"backend", bid, "endpoint", ep, "status", resp.StatusCode)
			return
		}

		// 2xx or caller-fault 4xx: relay.
		data, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			class := outcomeClass(r, backend.ClassTransport)
			leased.Rel(class, readErr.Error())
			tried[bid] = true
			if class == backend.ClassTransport {
				if next, ok := s.failoverNext(route, opts, tried, attempt, maxAttempts); ok {
					s.log.Warn("backend response read failed — failing over", "request_id", rid,
						"backend", bid, "attempt", attempt)
					leased = next
					continue
				}
			}
			if r.Context().Err() != nil {
				return // client gone; nothing left to write to
			}
			s.log.Error("reading backend response failed", "request_id", rid,
				"backend", bid, "err", readErr)
			writeError(w, http.StatusBadGateway, "backend_unavailable",
				fmt.Sprintf("backend %q: reading response: %v", bid, readErr))
			return
		}

		class := backend.ClassOK
		if resp.StatusCode >= 500 {
			class = backend.ClassServer // unreachable: 5xx failed over above
		}
		leased.Rel(class, "")
		dur := time.Since(fwdStart)
		tokens := 0
		if resp.StatusCode == http.StatusOK {
			// Echo the requested name so DSH session logs stay consistent.
			data = rewriteModelField(data, probe.Model)
			tokens = s.recordDecode(leased.B, data, dur.Seconds())
		}
		w.Header().Set("Content-Type", headerOr(resp.Header.Get("Content-Type"), "application/json"))
		w.Header().Set("X-Harp-Backend", bid)
		w.WriteHeader(resp.StatusCode)
		w.Write(data)

		s.log.Info("chat completion",
			"request_id", rid, "model", probe.Model, "wire_model", leased.B.Model,
			"backend", bid, "endpoint", ep, "status", resp.StatusCode,
			"affinity", leased.Affinity, "queued_ms", leased.QueuedMS,
			"tokens", tokens, "tps", tpsOf(tokens, dur.Seconds()),
			"duration_s", dur.Seconds(), "inflight", leased.B.Inflight())
		return
	}
}

// serveStream handles a streaming request. If no slot is free it checks
// the circuit state first (503 before any SSE commit), then either rejects
// or commits to an SSE response and queues with keep-alive comments; once
// committed, failures surface as SSE error events.
func (s *Server) serveStream(w http.ResponseWriter, r *http.Request, rid string, route *scheduler.Route, body []byte, probe *chatProbe, opts scheduler.AcquireOpts) {
	leased, ok := s.sched.TryAcquire(route, opts)
	if !ok {
		if !s.sched.AnyRoutable(route) {
			// Every backend on the route is parked: fail fast with 503
			// before committing to SSE (DESIGN §6.5/§8.1).
			s.log.Warn("stream refused: route circuit-open", "request_id", rid, "model", probe.Model)
			writeError(w, http.StatusServiceUnavailable, "circuit_open",
				"all backends for this route are circuit-open")
			return
		}
		if s.sched.QueueMode() == "reject" {
			w.Header().Set("Retry-After", strconv.Itoa(retrySeconds(s.sched.QueueMaxWait())))
			writeError(w, http.StatusTooManyRequests, "no_capacity", "all backends busy and queue mode is reject")
			return
		}
		// Hold path: commit to SSE, then queue with keep-alives.
		s.beginSSE(w)
		opts.OnQueued = func(depth, pos int) {
			fmt.Fprintf(w, ": harp queued (depth %d, position %d)\n\n", depth, pos)
			http.NewResponseController(w).Flush()
		}
		var err error
		leased, err = s.sched.Wait(r.Context(), route, opts)
		if err != nil {
			code := "queue_timeout"
			status := http.StatusTooManyRequests
			var qe *scheduler.QueueError
			if errors.As(err, &qe) {
				code = qe.Code
				status = qe.HTTPStatus()
				if status == http.StatusTooManyRequests {
					w.Header().Set("Retry-After", strconv.Itoa(retrySeconds(qe.RetryAfter)))
				}
			}
			s.streamError(w, code, err.Error())
			s.log.Warn("stream refused by queue policy", "request_id", rid, "model", probe.Model, "err", err)
			return
		}
	}
	s.streamForward(w, r, rid, route, leased, body, probe, opts)
}

func (s *Server) beginSSE(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
}

func (s *Server) streamError(w http.ResponseWriter, code, msg string) {
	fmt.Fprintf(w, "data: {\"error\":{\"message\":%q,\"type\":\"proxy_error\",\"code\":%q}}\n\n", msg, code)
	http.NewResponseController(w).Flush()
}

// streamForward forwards a streaming request and relays the SSE response.
// Requests may fail over to another backend of the pool before the first
// content chunk is relayed (DESIGN §8.2) — even on the hold path, where SSE
// headers are already committed; the connection simply continues on the new
// backend. On the fast path headers commit here with the backend's outcome;
// failures after the first chunk surface as SSE error events.
func (s *Server) streamForward(w http.ResponseWriter, r *http.Request, rid string, route *scheduler.Route, leased *scheduler.Leased, body []byte, probe *chatProbe, opts scheduler.AcquireOpts) {
	maxAttempts := s.Cfg().RetryMaxAttempts()
	tried := map[string]bool{}
	for attempt := 1; ; attempt++ {
		bid := leased.B.ID
		// Pools may mix models: the outbound model comes from the selected
		// backend, rebuilt after every (re)lease — including after failover.
		fwd := buildForwardBody(body, leased.B.Model, probe.Stream)
		fwdStart := time.Now()
		resp, ep, ferr := leased.B.ForwardChatCompletions(r.Context(), fwd)
		if ferr != nil {
			leased.Rel(outcomeClass(r, backend.ClassTransport), ferr.Error())
			tried[bid] = true
			s.log.Error("backend forward failed (stream)", "request_id", rid, "model", probe.Model,
				"backend", bid, "err", ferr, "attempt", attempt)
			if next, ok := s.failoverNext(route, opts, tried, attempt, maxAttempts); ok {
				s.log.Warn("stream failing over before first chunk", "request_id", rid,
					"from", bid, "to", next.B.ID, "attempt", attempt)
				leased = next
				continue
			}
			if r.Context().Err() != nil {
				return // client gone; nothing left to write to
			}
			if sseCommitted(w) {
				s.streamError(w, "backend_unavailable", fmt.Sprintf("backend %q: %v", bid, ferr))
			} else {
				writeError(w, http.StatusBadGateway, "backend_unavailable",
					fmt.Sprintf("backend %q: %v", bid, ferr))
			}
			return
		}
		if isRetryableStatus(resp.StatusCode) {
			// 5xx/408 before the first content chunk: failover candidate.
			data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			leased.Rel(backend.ClassServer, resp.Status)
			tried[bid] = true
			s.log.Warn("stream backend error before first chunk", "request_id", rid,
				"backend", bid, "status", resp.StatusCode, "attempt", attempt)
			if next, ok := s.failoverNext(route, opts, tried, attempt, maxAttempts); ok {
				leased = next
				continue
			}
			if sseCommitted(w) {
				s.streamError(w, "backend_error", fmt.Sprintf("backend %q returned %s", bid, resp.Status))
			} else {
				w.Header().Set("Content-Type", headerOr(resp.Header.Get("Content-Type"), "application/json"))
				w.Header().Set("X-Harp-Backend", bid)
				w.WriteHeader(resp.StatusCode)
				w.Write(data)
			}
			return
		}

		if !sseCommitted(w) {
			w.Header().Set("X-Harp-Backend", bid)
			if resp.StatusCode != http.StatusOK {
				// 4xx / 429 pre-commit: relay the backend's response as-is.
				data, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				w.Header().Set("Content-Type", headerOr(resp.Header.Get("Content-Type"), "application/json"))
				w.WriteHeader(resp.StatusCode)
				w.Write(data)
				// 4xx is caller-fault; only 5xx should feed the circuit breaker.
				class := backend.ClassServer
				if resp.StatusCode >= 400 && resp.StatusCode < 500 {
					class = backend.ClassClient
				}
				leased.Rel(class, resp.Status)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("Connection", "keep-alive")
			w.WriteHeader(http.StatusOK)
		} else if resp.StatusCode != http.StatusOK {
			// Committed hold-path stream + non-retryable error: SSE event.
			resp.Body.Close()
			s.streamError(w, "backend_error", fmt.Sprintf("backend %q returned %s", bid, resp.Status))
			class := backend.ClassServer
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				class = backend.ClassClient
			}
			leased.Rel(class, resp.Status)
			return
		}

		class, errStr, tokens, pureTPS := s.relayStream(w, resp, probe.Model)
		resp.Body.Close()
		// Duration must span the full relay (generation), not the
		// response-header latency — streams commit headers immediately
		// and then generate for seconds or minutes.
		dur := time.Since(fwdStart)
		// Only record speed samples on clean completion; truncated streams
		// produce misleading t/s values that poison routing weight.
		if class == backend.ClassOK && tokens > 0 {
			leased.B.RecordDecode(tokens, dur.Seconds())
			// Record pure decode speed if the server reported it (llama.cpp).
			if pureTPS > 0 {
				leased.B.RecordDecodePure(pureTPS)
			}
		}
		if class == backend.ClassTransport {
			class = outcomeClass(r, class)
		}
		leased.Rel(class, errStr)
		s.log.Info("chat stream",
			"request_id", rid, "model", probe.Model, "wire_model", leased.B.Model,
			"backend", bid, "endpoint", ep, "status", resp.StatusCode,
			"affinity", leased.Affinity, "queued_ms", leased.QueuedMS,
			"tokens", tokens, "tps", tpsOf(tokens, dur.Seconds()),
			"duration_s", dur.Seconds(), "inflight", leased.B.Inflight())
		return
	}
}

// relayStream copies a backend SSE response to the client, rewriting each
// chunk's model field to the requested name. Returns the outcome class, any
// error string, the completion token count from usage, and the pure decode
// speed if the server reported it (0 when absent).
func (s *Server) relayStream(w http.ResponseWriter, resp *http.Response, requestedModel string) (class backend.Class, errStr string, tokens int, pureTPS float64) {
	rc := http.NewResponseController(w)
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		out := line
		if payload, ok := sseDataPayload(line); ok && !bytes.Equal(payload, []byte("[DONE]")) {
			var m map[string]any
			if err := json.Unmarshal(payload, &m); err == nil {
				m["model"] = requestedModel
				if reb, err := json.Marshal(m); err == nil {
					out = append([]byte("data: "), reb...)
				}
				if u, ok := m["usage"].(map[string]any); ok {
					if ct, ok := u["completion_tokens"].(float64); ok {
						tokens = int(ct)
					}
				}
				// Extract pure decode speed if present (llama.cpp timings).
				if t, ok := m["timings"].(map[string]any); ok {
					if pps, ok := t["predicted_per_second"].(float64); ok && pps > 0 {
						pureTPS = pps
					}
				}
			}
		}
		if _, err := w.Write(out); err != nil {
			return backend.ClassTransport, err.Error(), tokens, pureTPS // client gone
		}
		if _, err := w.Write([]byte("\n")); err != nil {
			return backend.ClassTransport, err.Error(), tokens, pureTPS
		}
		rc.Flush()
	}
	if err := scanner.Err(); err != nil {
		// Backend died mid-stream: best-effort error event, then close.
		fmt.Fprintf(w, "data: {\"error\":{\"message\":%q,\"type\":\"proxy_error\",\"code\":\"stream_interrupted\"}}\n\n", err.Error())
		rc.Flush()
		return backend.ClassTransport, err.Error(), tokens, pureTPS
	}
	return backend.ClassOK, "", tokens, pureTPS
}

func sseDataPayload(line []byte) ([]byte, bool) {
	rest, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok {
		return nil, false
	}
	rest = bytes.TrimPrefix(rest, []byte(" "))
	return rest, true
}

func sseCommitted(w http.ResponseWriter) bool {
	return w.Header().Get("Content-Type") == "text/event-stream"
}

// affinityKey derives the conversation stickiness key: an explicit session
// header wins; otherwise a fingerprint of system + first user message +
// tool names (stable across turns, distinct between conversations).
func (s *Server) affinityKey(r *http.Request, probe *chatProbe) string {
	if !s.Cfg().AffinityEnabled() {
		return ""
	}
	if sid := firstNonEmpty(r.Header.Get("X-Session-Id"), r.Header.Get("X-Harp-session")); sid != "" {
		return "sid:" + sid
	}
	return fingerprint(probe)
}

func fingerprint(probe *chatProbe) string {
	if len(probe.Messages) == 0 {
		return ""
	}
	var sys, firstUser strings.Builder
	sawUser := false
	for _, m := range probe.Messages {
		switch m.Role {
		case "system", "developer":
			sys.WriteString(extractText(m.Content))
			sys.WriteString("\x00")
		case "user":
			if !sawUser {
				sawUser = true
				firstUser.WriteString(extractText(m.Content))
			}
		}
	}
	if !sawUser {
		return ""
	}
	var tools []string
	for _, t := range probe.Tools {
		if t.Function.Name != "" {
			tools = append(tools, t.Function.Name)
		}
	}
	h := sha256.New()
	h.Write([]byte("s:"))
	h.Write([]byte(sys.String()))
	h.Write([]byte("u:"))
	h.Write([]byte(firstUser.String()))
	if len(tools) > 0 {
		h.Write([]byte("t:"))
		h.Write([]byte(strings.Join(tools, ",")))
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

// extractText pulls the text out of a message content field, which may be
// a plain string or an array of content parts.
func extractText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err == nil {
		var sb strings.Builder
		for _, p := range parts {
			if p.Type == "text" || p.Text != "" {
				sb.WriteString(p.Text)
			}
		}
		return sb.String()
	}
	return string(raw)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// buildForwardBody rewrites the outbound model to the selected node's model
// id and (for streams) asks the backend for usage accounting. On any parse
// failure the original body passes through untouched.
func buildForwardBody(body []byte, model string, stream bool) []byte {
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return body
	}
	m["model"] = model
	if stream {
		if _, ok := m["stream_options"].(map[string]any); !ok {
			m["stream_options"] = map[string]any{"include_usage": true}
		}
	}
	out, err := json.Marshal(m)
	if err != nil {
		return body
	}
	return out
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.StatusPayload())
}

// StatusPayload builds the /status document: uptime, listen address, queue
// and affinity stats, the flat backend rows, and the pools→nodes WYSIWYG
// mirror (including nodes parked with enabled: false). Backends are
// identified as pool/node so a node duplicated across pools stays
// distinguishable (DESIGN §9, goal 6). The admin plane reuses this shape. Node API keys are deliberately
// absent -- only a has_api_key boolean is exposed -- so the document is safe
// to serve on the unauthenticated LAN port; keys are set write-only through
// the admin Replace-key flow (an update omitting the key retains it).
func (s *Server) StatusPayload() map[string]any {
	// Backends are identified as pool/node, so a node duplicated across
	// pools stays distinguishable. The flat "backends" array lists the
	// active backend instances; the "pools" block mirrors every configured
	// node grouped by pool — including nodes parked with enabled: false —
	// so the config's WYSIWYG view is fully visible (DESIGN §9, goal 6).
	byID := map[string]*backend.Backend{}
	for _, b := range s.sched.Backends() {
		byID[b.ID] = b
	}

	rows := make([]map[string]any, 0, len(s.sched.Backends()))
	poolNodes := map[string][]map[string]any{}
	for _, d := range s.sched.NodeDefs() {
		b := byID[d.ID]
		if b == nil {
			// Parked by config: visible, but no runtime state. The full
			// configured shape is included so the admin UI can edit it.
			poolNodes[d.Pool] = append(poolNodes[d.Pool], map[string]any{
				"id":              d.ID,
				"pool":            d.Pool,
				"name":            d.Name,
				"model":           d.Model,
				"state":           "disabled",
				"endpoints":       d.Endpoints,
				"base_urls":       d.BaseURLs,
				"enabled":         false,
				"has_api_key":     d.APIKey != "",
				"max_concurrency": d.MaxConcurrency,
				"weight":          d.Weight,
				"effort":          d.Effort,
				"health_path":     d.HealthPath,
				"compat": map[string]any{
					"maxTokensField":        d.Compat.MaxTokensField,
					"supportsDeveloperRole": d.Compat.SupportsDeveloperRole,
					"thinking":              d.Compat.Thinking,
				},
			})
			continue
		}
		st := b.Stats()
		row := map[string]any{
			"id":              st.ID,
			"pool":            d.Pool,
			"name":            d.Name,
			"model":           st.Model,
			"state":           st.State.String(),
			"endpoints":       st.Endpoints,
			"inflight":        st.Inflight,
			"capacity":        st.Capacity,
			"weight":          st.Weight,
			"measured_weight": st.MeasuredWt,
			"per_slot_weight": func() float64 {
				if st.Capacity > 0 && st.MeasuredWt > 0 {
					return st.MeasuredWt / float64(st.Capacity)
				}
				return 0
			}(),
			"requests":            st.Requests,
			"errors":              st.Errors,
			"probe_fails":         st.ProbeFails,
			"req_fails":           st.ReqFails,
			"last_endpoint":       st.LastEndpoint,
			"avg_decode_tps":      st.DecodeTPS,
			"avg_decode_pure_tps": st.DecodePureTPS,
			"inflight_ids":        st.InflightIDs,
			"degraded":            s.sched.BackendDegraded(st.ID),
			// Configured shape (for the admin edit forms):
			"base_urls":       d.BaseURLs,
			"enabled":         true,
			"has_api_key":     d.APIKey != "",
			"max_concurrency": d.MaxConcurrency,
			"effort":          d.Effort,
			"health_path":     d.HealthPath,
			"compat": map[string]any{
				"maxTokensField":        d.Compat.MaxTokensField,
				"supportsDeveloperRole": d.Compat.SupportsDeveloperRole,
				"thinking":              d.Compat.Thinking,
			},
		}
		if !st.OpenUntil.IsZero() {
			row["open_until"] = st.OpenUntil.UTC().Format(time.RFC3339)
		}
		if b.ForceEffort != "" {
			row["force_effort"] = b.ForceEffort
		}
		if b.DefaultEffort != "" {
			row["default_effort"] = b.DefaultEffort
		}
		if st.LastProbe != "" {
			row["last_probe"] = st.LastProbe
			row["last_probe_at"] = st.LastProbeAt.UTC().Format(time.RFC3339)
		}
		if st.LastErr != "" {
			row["last_error"] = st.LastErr
		}
		rows = append(rows, row)
		poolNodes[d.Pool] = append(poolNodes[d.Pool], row)
	}

	pools := map[string]any{}
	for _, p := range s.sched.Pools() {
		entry := map[string]any{"nodes": poolNodes[p.Name]}
		if p.Effort != "" {
			entry["effort"] = p.Effort
		}
		if p.DisplayName != "" {
			entry["display_name"] = p.DisplayName
		}
		pools[p.Name] = entry
	}

	depth, oldest := s.sched.QueueStats()
	affEntries, affHits, affMisses, affOverflows := s.sched.AffinityStats()

	return map[string]any{
		"uptime_s": int(time.Since(s.start).Seconds()),
		"listen":   s.Cfg().Listen,
		"queue": map[string]any{
			"mode":          s.Cfg().Defaults.Queue.Mode,
			"max_wait":      s.Cfg().Defaults.Queue.MaxWait,
			"max_depth":     s.Cfg().Defaults.Queue.MaxDepth,
			"depth":         depth,
			"oldest_wait_s": int(oldest.Seconds()),
		},
		"affinity": map[string]any{
			"enabled":   s.sched.AffinityEnabled(),
			"entries":   affEntries,
			"hits":      affHits,
			"misses":    affMisses,
			"overflows": affOverflows,
		},
		"backends": rows,
		"pools":    pools,
	}
}

// rewriteModelField sets the top-level "model" field of a JSON object.
// Any parse failure passes the original bytes through untouched. Key order
// may change (map re-marshal); field semantics are preserved.
func rewriteModelField(data []byte, model string) []byte {
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return data
	}
	m["model"] = model
	out, err := json.Marshal(m)
	if err != nil {
		return data
	}
	return out
}

func headerOr(got, fallback string) string {
	if got == "" {
		return fallback
	}
	return got
}
