// Package fakebackend provides in-process OpenAI-compatible stub servers
// for tests: they record concurrency, latency, cancellations, and which
// requests reached them, and they enforce their slot limit by answering
// 429 when oversubscribed — so a proxy bug fails tests loudly. Fakes can
// also be killed and revived mid-test (Kill/Revive) to simulate node
// failures and recoveries on the same address.
package fakebackend

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Request records one chat-completion request that reached the fake.
type Request struct {
	Model   string
	Content string
	Stream  bool
	At      time.Time
}

// Fake is a stub OpenAI-compatible backend.
type Fake struct {
	ID    string
	Model string // model id reported in responses

	mux     *http.ServeMux
	srv     *http.Server
	ln      net.Listener
	addr    string
	delayNS atomic.Int64
	sem     chan struct{}

	mu         sync.Mutex
	current    int
	maxCurrent int
	requests   []Request
	raws       []string // request bodies as received, for compat assertions
	cancelled  int
	overserved int // requests that found all slots busy (proxy bug tripwire)
	failStatus int // when != 0, chat requests answer with this status instead
}

// New starts a fake backend. It serves POST /v1/chat/completions (JSON and
// SSE), GET /v1/models, and GET /health under the /v1 prefix. Every request
// takes delay per generation step before answering; more than slots
// simultaneous requests are answered with 429.
func New(id string, model string, slots int, delay time.Duration) *Fake {
	if slots < 1 {
		slots = 1
	}
	f := &Fake{ID: id, Model: model, sem: make(chan struct{}, slots)}
	f.delayNS.Store(int64(delay))
	f.mux = f.buildMux()
	f.start()
	return f
}

// delayNow returns the current per-step delay. SetDelay can change it
// mid-flight; sleeps already scheduled keep the value they were given.
func (f *Fake) delayNow() time.Duration { return time.Duration(f.delayNS.Load()) }

// SetDelay changes the per-step delay for requests handled from now on.
func (f *Fake) SetDelay(d time.Duration) { f.delayNS.Store(int64(d)) }

func (f *Fake) buildMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"object": "list",
			"data":   []map[string]any{{"id": f.Model, "object": "model", "owned_by": "fakebackend"}},
		})
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		io.WriteString(w, "ok")
	})
	mux.HandleFunc("POST /v1/chat/completions", f.handleChat)
	return mux
}

// start listens on a fresh loopback port and begins serving.
func (f *Fake) start() {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic("fakebackend: listen: " + err.Error())
	}
	f.ln = ln
	f.addr = ln.Addr().String()
	f.srv = &http.Server{Handler: f.mux}
	go f.srv.Serve(ln)
}

func (f *Fake) handleChat(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Model    string `json:"model"`
		Stream   bool   `json:"stream"`
		Messages []struct {
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	body, _ := io.ReadAll(r.Body)
	json.Unmarshal(body, &req)
	f.mu.Lock()
	f.raws = append(f.raws, string(body))
	fail := f.failStatus
	f.mu.Unlock()
	content := ""
	if len(req.Messages) > 0 {
		var s string
		if json.Unmarshal(req.Messages[0].Content, &s) == nil {
			content = s
		}
	}
	if fail != 0 {
		// Injected failure for failover/breaker tests: answer with the
		// configured status and a JSON error body, no slot consumed. The
		// request still counts as having reached the backend.
		f.mu.Lock()
		f.requests = append(f.requests, Request{Model: req.Model, Content: content, Stream: req.Stream, At: time.Now()})
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(fail)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "fake " + f.ID + ": injected failure",
				"type":    "server_error",
				"code":    "injected",
			},
		})
		return
	}

	// Tripwire: refuse to run more than `slots` concurrently.
	select {
	case f.sem <- struct{}{}:
		defer func() { <-f.sem }()
	default:
		f.mu.Lock()
		f.overserved++
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "fake " + f.ID + ": all slots busy (proxy oversubscribed)",
				"type":    "server_error",
				"code":    "slots_full",
			},
		})
		return
	}

	f.mu.Lock()
	f.current++
	if f.current > f.maxCurrent {
		f.maxCurrent = f.current
	}
	f.requests = append(f.requests, Request{Model: req.Model, Content: content, Stream: req.Stream, At: time.Now()})
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.current--
		f.mu.Unlock()
	}()

	if req.Stream {
		f.streamResponse(w, r)
		return
	}

	select {
	case <-time.After(f.delayNow()):
	case <-r.Context().Done():
		f.cancel()
		return
	}

	resp := map[string]any{
		"id":     "chatcmpl-fake-" + f.ID,
		"object": "chat.completion",
		"model":  f.Model,
		"choices": []map[string]any{{
			"index":         0,
			"message":       map[string]any{"role": "assistant", "content": "pong from " + f.ID},
			"finish_reason": "stop",
		}},
		"usage": map[string]any{"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// streamResponse emits a small OpenAI-shaped SSE sequence, one chunk per
// delay step, so cancellation and relay behavior are observable.
func (f *Fake) streamResponse(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flush := func() { http.NewResponseController(w).Flush() }

	chunks := []string{
		fmt.Sprintf(`{"id":"c1","object":"chat.completion.chunk","model":%q,"choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}`, f.Model),
		fmt.Sprintf(`{"id":"c1","object":"chat.completion.chunk","model":%q,"choices":[{"index":0,"delta":{"content":"po"},"finish_reason":null}]}`, f.Model),
		fmt.Sprintf(`{"id":"c1","object":"chat.completion.chunk","model":%q,"choices":[{"index":0,"delta":{"content":"ng"},"finish_reason":null}]}`, f.Model),
		fmt.Sprintf(`{"id":"c1","object":"chat.completion.chunk","model":%q,"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}`, f.Model),
	}
	for _, c := range chunks {
		select {
		case <-time.After(f.delayNow()):
		case <-r.Context().Done():
			f.cancel()
			return
		}
		fmt.Fprintf(w, "data: %s\n\n", c)
		flush()
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
	flush()
}

func (f *Fake) cancel() {
	f.mu.Lock()
	f.cancelled++
	f.mu.Unlock()
}

// Close shuts the fake down.
func (f *Fake) Close() { f.srv.Close() }

// Kill stops serving abruptly: in-flight requests are reset and new dials
// are refused — a simulated dead node. Revive brings it back on the same
// address, so recovery tests need no proxy restart.
func (f *Fake) Kill() { f.srv.Close() }

// Revive restarts the fake on its original address. Rebinding can need a
// few retries while the OS releases the port.
func (f *Fake) Revive() error {
	var ln net.Listener
	var err error
	for i := 0; i < 40; i++ {
		ln, err = net.Listen("tcp", f.addr)
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil {
		return err
	}
	f.ln = ln
	f.srv = &http.Server{Handler: f.mux}
	go f.srv.Serve(ln)
	return nil
}

// BaseURL returns the fake's origin (no /v1 — the proxy normalizes).
func (f *Fake) BaseURL() string { return "http://" + f.addr }

// MaxConcurrency reports the highest number of simultaneous requests ever
// observed. Must stay <= the configured slot count.
func (f *Fake) MaxConcurrency() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxCurrent
}

// RequestCount returns how many requests reached the fake.
func (f *Fake) RequestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

// Requests returns a copy of the recorded requests, in arrival order.
func (f *Fake) Requests() []Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Request(nil), f.requests...)
}

// Cancelled counts requests whose client/proxy disconnected mid-generation.
func (f *Fake) Cancelled() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cancelled
}

// Overserved counts requests that arrived while all slots were busy —
// always zero unless the proxy broke its slot invariant.
func (f *Fake) Overserved() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.overserved
}

// SetFailStatus makes chat requests answer with the given status (and a
// JSON error body) instead of serving, so tests can exercise failover and
// the breaker. Zero restores normal serving.
func (f *Fake) SetFailStatus(code int) {
	f.mu.Lock()
	f.failStatus = code
	f.mu.Unlock()
}

// LastRaw returns the most recent request body exactly as the backend
// received it (after the proxy's compat translation). Empty until a
// request arrives.
func (f *Fake) LastRaw() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.raws) == 0 {
		return ""
	}
	return f.raws[len(f.raws)-1]
}
