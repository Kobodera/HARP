// Package scheduler decides which backend serves each request: pool
// resolution, slot acquisition with a FIFO queue, conversation affinity,
// and least-inflight routing.
package scheduler

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"harp/internal/backend"
	"harp/internal/config"
)

// Route describes how a requested model name resolves: a pool name plus
// its candidate backends, in config order. Every route is a pool — a
// single-node pool is simply a candidate set of one (DESIGN §6.2).
type Route struct {
	PoolName   string
	Candidates []*backend.Backend
}

// Pool is the member set behind one caller-facing name: the backends built
// from the pool's node definitions, in config order.
type Pool struct {
	Name        string
	DisplayName string // human-readable label for UIs; empty = use Name
	Effort      string // pool-level default effort (from config)
	Nodes       []*backend.Backend
}

// NodeDef is the config-level view of one node for /status reporting:
// every pool's nodes in config order, including nodes parked with
// enabled: false (they have no Backend instance). It carries the full
// configured shape so the admin UI can render edit forms from /status alone
// — what you see is exactly what is configured (WYSIWYG).
type NodeDef struct {
	ID             string // pool/node — the backend identity
	Pool           string
	Name           string
	Model          string
	Endpoints      []string
	Enabled        bool
	BaseURLs       []string // raw configured base URLs (pre-normalization display)
	APIKey         string
	MaxConcurrency int
	Weight         float64
	Effort         string
	HealthPath     string
	Compat         config.BackendCompat
}

// QueueError reports a backpressure outcome worth a 429 or 503.
type QueueError struct {
	Code       string
	RetryAfter time.Duration
	Msg        string
}

func (e *QueueError) Error() string { return e.Msg }

// HTTPStatus returns the appropriate HTTP status code for this error.
// circuit_open → 503 (service unavailable); everything else → 429 (too many requests).
func (e *QueueError) HTTPStatus() int {
	if e.Code == "circuit_open" {
		return http.StatusServiceUnavailable
	}
	return http.StatusTooManyRequests
}

// AcquireOpts carries per-request scheduling hints.
type AcquireOpts struct {
	// AffinityKey, when non-empty, prefers the backend remembered for this
	// conversation (scoped within the route's pool).
	AffinityKey string
	// RequestID identifies the request for the dashboard's in-flight job
	// list; it is recorded on the backend for the lease's lifetime.
	RequestID string
	// OnQueued, when set, is called immediately on entering the queue and
	// periodically while waiting (used for streaming keep-alives).
	OnQueued func(depth, position int)
}

type waiter struct {
	route      *Route
	candidates map[string]bool // backend IDs this waiter accepts
	ch         chan *Leased    // buffered(1); the dispatcher hands over a lease
	created    time.Time
	served     bool
	rid        string // request id to record on the granted lease
	expired    chan struct{}
	closeOnce  sync.Once
}

func (w *waiter) expire() { w.closeOnce.Do(func() { close(w.expired) }) }

// fleet is an immutable snapshot of the routing state. All fields are
// written once at construction and never mutated afterwards — readers load
// the atomic pointer once and work with the snapshot lock-free. During a
// reload, buildFleet constructs a NEW fleet and swaps the pointer atomically;
// backend instances themselves are shared (sameRouting reuses them) but each
// has its own internal mutex for state.
type fleet struct {
	backends  []*backend.Backend
	byID      map[string]*backend.Backend
	pools     map[string]*Pool
	poolOrder []string
	nodeDefs  []NodeDef      // every configured node, config order (pools, then nodes within a pool)
	priority  map[string]int // backend id → per-pool priority (0-based index within its pool)

	// Queue and overflow settings — part of the immutable snapshot so they
	// update atomically with backends on reload.
	queueMode             string
	queueMaxWait          time.Duration
	queueMaxDepth         int
	overflowDegraded      bool
	overflowInflightRatio float64
}

// Scheduler holds the fleet and resolves/routes requests across it.
type Scheduler struct {
	fleet atomic.Pointer[fleet] // immutable snapshot; swapped atomically on reload

	aff *AffinityCache

	mu      sync.Mutex
	waiters []*waiter // FIFO

	// probeCtx owns the active health-probe loops. Set once at startup via
	// SetProbeContext; Reload re-arms probes on the freshly built fleet with
	// it so a config swap never leaves the pool dark. Nil (test harnesses)
	// leaves probe lifecycle to the caller.
	probeCtx context.Context
}

// New builds the scheduler from validated config.
func New(cfg *config.Config) (*Scheduler, error) {
	s := &Scheduler{}
	f := s.buildFleet(cfg)
	s.fleet.Store(f)
	s.aff = NewAffinityCache(cfg.AffinityEnabled(), cfg.AffinityTTL(), cfg.Affinity.MaxEntries)
	return s, nil
}

// SetProbeContext records the context that owns the active health-probe
// loops. Call it once at startup, before serving. Reload re-arms probes on
// the post-swap fleet with it; a nil ctx disables re-arming (in-process test
// harnesses drive probes manually via probeOnce).
func (s *Scheduler) SetProbeContext(ctx context.Context) { s.probeCtx = ctx }

// rawBaseURLs returns the node's configured base URLs in their raw form
// (what the operator typed), falling back to the normalized endpoints when
// the raw fields were not preserved. Used for /status display so the admin
// UI shows the config as written, not a re-normalized variant.
func rawBaseURLs(n *config.Node) []string {
	if len(n.BaseURLs) > 0 {
		return append([]string(nil), n.BaseURLs...)
	}
	if n.BaseURL != "" {
		return []string{n.BaseURL}
	}
	return n.Endpoints()
}

// buildFleet populates the scheduler's routing state from cfg: one Backend
// per (pool, node) pair, identified as "pool/node" (DESIGN §4/§9). A node
// listed in two pools is written twice and gets two independent backends —
// separate slots, health, and affinity entries. No dedupe. The caller owns
// s.mu; this is only ever called before the scheduler is published (New) or
// on a fully-built candidate during Reload.
func (s *Scheduler) buildFleet(cfg *config.Config) *fleet {
	f := &fleet{
		byID:     map[string]*backend.Backend{},
		pools:    map[string]*Pool{},
		priority: map[string]int{},

		queueMode:     cfg.Defaults.Queue.Mode,
		queueMaxWait:  cfg.QueueMaxWait(),
		queueMaxDepth: cfg.Defaults.Queue.MaxDepth,

		overflowDegraded:      cfg.OverflowDegradedEnabled(),
		overflowInflightRatio: cfg.OverflowInflightRatio(),
	}
	for _, pc := range cfg.Pools {
		p := &Pool{Name: pc.Name, DisplayName: pc.DisplayName, Effort: pc.Effort}
		for _, nc := range pc.Nodes {
			id := pc.Name + "/" + nc.Name
			def := NodeDef{
				ID:             id,
				Pool:           pc.Name,
				Name:           nc.Name,
				Model:          nc.Model,
				Endpoints:      nc.Endpoints(),
				Enabled:        nc.IsEnabled(),
				BaseURLs:       rawBaseURLs(&nc),
				APIKey:         nc.APIKey,
				MaxConcurrency: nc.MaxConcurrency,
				Weight:         nc.Weight,
				Effort:         nc.Effort,
				HealthPath:     nc.HealthPath,
				Compat:         nc.Compat,
			}
			f.nodeDefs = append(f.nodeDefs, def)
			if !def.Enabled {
				continue // disabled: configured but not part of the fleet
			}
			b, err := backend.New(backend.Params{
				ID:             id,
				Endpoints:      nc.Endpoints(),
				APIKey:         nc.APIKey,
				Weight:         nc.Weight,
				Model:          nc.Model,
				MaxConcurrency: nc.MaxConcurrency,
				DialTimeout:    cfg.DialTimeout(),
				HealthPath:     nc.HealthPath,
				ForceEffort:    nc.Effort,
				DefaultEffort:  pc.Effort,
				Compat: backend.Compat{
					MaxTokensField:        nc.Compat.MaxTokensField,
					SupportsDeveloperRole: nc.Compat.SupportsDeveloperRole,
					Thinking:              nc.Compat.Thinking,
				},
				Health: backend.HealthConfig{
					Interval:         cfg.HealthInterval(),
					Timeout:          cfg.HealthTimeout(),
					ProbeThreshold:   cfg.ProbeThreshold(),
					RequestThreshold: cfg.RequestThreshold(),
					Cooldown:         cfg.HealthCooldown(),
				},
			})
			if err != nil {
				// buildFleet only runs on validated config or a candidate
				// fleet; a failure here is a programming error, not user input.
				panic(fmt.Sprintf("scheduler: build backend %q: %v", id, err))
			}
			// When a parked backend recovers, offer its freed capacity to any
			// queued waiter before the next request arrives.
			b.SetOnRecovered(func() { s.handoffOnRecovery(b) })
			// Per-pool priority: the node's index within its pool (0-based).
			f.priority[id] = len(p.Nodes)
			f.backends = append(f.backends, b)
			f.byID[id] = b
			p.Nodes = append(p.Nodes, b)
		}
		f.pools[pc.Name] = p
		f.poolOrder = append(f.poolOrder, pc.Name)
	}
	return f
}

// Backends returns all backends in config order.
func (s *Scheduler) Backends() []*backend.Backend { return s.fleet.Load().backends }

// Pools returns all pools in config order.
func (s *Scheduler) Pools() []*Pool {
	f := s.fleet.Load()
	out := make([]*Pool, 0, len(f.poolOrder))
	for _, name := range f.poolOrder {
		out = append(out, f.pools[name])
	}
	return out
}

// NodeDefs returns every configured node in config order (pools, then
// nodes within each pool), disabled ones included — the full WYSIWYG view
// for /status.
func (s *Scheduler) NodeDefs() []NodeDef { return append([]NodeDef(nil), s.fleet.Load().nodeDefs...) }

// ReloadResult reports what a reload changed, for logging and the admin UI.
type ReloadResult struct {
	Reused         []string // pool/node ids kept as live backend instances
	Created        []string // new backends started from scratch
	Retired        []string // removed or redefined backends (probes stopped)
	WaitersDropped int      // queued requests expired because their route changed
}

// Reload swaps the fleet to cfg under the scheduler lock. The candidate is
// built and validated fully before anything live changes, so an invalid
// config leaves the running fleet untouched. Backends whose pool/node
// identity AND routing-relevant fields (model, endpoints, capacity, weight,
// tps baseline, effort, compat, api key, health path) are unchanged keep
// their live instance — circuit state, failure counters, decode-t/s history,
// and endpoint stickiness survive the swap. Everything else is rebuilt;
// retired backends stop probing. Queued waiters whose candidate set no
// longer matches the new fleet expire with code "fleet_reloaded" (their
// clients retry); leases already granted finish on their old backend
// untouched.
func (s *Scheduler) Reload(cfg *config.Config) (res ReloadResult, err error) {
	// Build the candidate fleet off to the side; a failure here must not
	// touch the live scheduler. buildFleet panics on backend.New errors,
	// which cannot happen for validated config — recover just in case.
	old := s.fleet.Load()
	defer func() {
		if r := recover(); r != nil {
			res = ReloadResult{}
			err = fmt.Errorf("reload: %v", r)
		}
	}()
	cand := s.buildFleet(cfg)

	s.mu.Lock()
	defer s.mu.Unlock()

	// Reuse live instances whose identity and routing-relevant fields match.
	for _, nb := range cand.backends {
		ob, ok := old.byID[nb.ID]
		if !ok || !sameRouting(ob, nb) {
			res.Created = append(res.Created, nb.ID)
			continue
		}
		nb.RestoreState(ob.Snapshot())
		// Share the slot channel across generations: the retired instance
		// keeps releasing its in-flight leases into it while the replacement
		// acquires from it, so total concurrency stays <= max_concurrency
		// (sameRouting guarantees equal capacity here). The Created path
		// (capacity/routing change) keeps a fresh channel by design.
		nb.AdoptSemaphore(ob)
		cand.byID[nb.ID] = nb // reuse the live instance
		res.Reused = append(res.Reused, nb.ID)
	}
	// Retire the old fleet: cancel every old instance's probe loop. A
	// carried-over backend hands its state to the fresh instance (re-armed
	// below); a removed one is gone for good. Either way the old goroutine
	// must stop, or it keeps probing an object no longer in the fleet.
	for _, ob := range old.backends {
		ob.StopProbes()
		if cand.byID[ob.ID] == nil {
			res.Retired = append(res.Retired, ob.ID)
		}
	}

	// Swap the routing state atomically.
	s.fleet.Store(cand)

	// Expire waiters whose candidate set no longer matches the new fleet.
	// Their clients get a retryable error; leases already granted are
	// untouched and finish on their old backend.
	for i := 0; i < len(s.waiters); {
		w := s.waiters[i]
		if w.served {
			i++
			continue
		}
		stale := false
		for id := range w.candidates {
			if cand.byID[id] == nil {
				stale = true
				break
			}
		}
		if stale {
			w.served = true // block any racing handoff
			s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
			w.ch <- nil // sentinel: the wait loop turns this into fleet_reloaded
			res.WaitersDropped++
			continue
		}
		i++
	}

	// Preserve affinity entries for backends that survived the reload.
	// Only prune entries pointing to retired backends; conversations sticky
	// to unchanged nodes keep their mapping. Update TTL/enabled/maxEntries
	// in case config changed them.
	validIDs := make(map[string]bool, len(cand.byID))
	for id := range cand.byID {
		validIDs[id] = true
	}
	s.aff.mu.Lock()
	s.aff.enabled = cfg.AffinityEnabled()
	if ttl := cfg.AffinityTTL(); ttl > 0 {
		s.aff.ttl = ttl
	}
	if me := cfg.Affinity.MaxEntries; me > 0 {
		s.aff.maxEntries = me
	}
	s.aff.mu.Unlock()
	s.aff.RetainFor(validIDs)

	// Re-arm health probes on the live fleet. buildFleet hands back fresh
	// Backend objects with no probe goroutine, and the retired instances above
	// just had theirs cancelled - without this the post-reload fleet goes
	// dark: no active health checks, and an open circuit never runs its
	// half-open trial to recover (DESIGN 8.1).
	if s.probeCtx != nil {
		for _, nb := range cand.backends {
			nb.StartProbes(s.probeCtx)
		}
	}

	return res, nil
}

// sameRouting reports whether two backends with the same ID can share live
// state: every field that changes routing or wire behavior must match.
func sameRouting(a, b *backend.Backend) bool {
	return a.Model == b.Model &&
		a.MaxConcurrency == b.MaxConcurrency &&
		a.Weight == b.Weight &&
		a.ForceEffort == b.ForceEffort &&
		a.DefaultEffort == b.DefaultEffort &&
		a.APIKey == b.APIKey &&
		a.HealthPath == b.HealthPath &&
		eqStrings(a.Endpoints, b.Endpoints) &&
		a.CompatFingerprint() == b.CompatFingerprint()
}

func eqStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// QueueMode reports the configured queue mode ("hold" or "reject").
func (s *Scheduler) QueueMode() string { return s.fleet.Load().queueMode }

// QueueMaxWait returns the configured maximum queue wait.
func (s *Scheduler) QueueMaxWait() time.Duration { return s.fleet.Load().queueMaxWait }

// QueueStats returns current depth and the oldest waiter's age.
func (s *Scheduler) QueueStats() (depth int, oldest time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.waiters) == 0 {
		return 0, 0
	}
	return len(s.waiters), time.Since(s.waiters[0].created)
}

// AffinityStats returns cache entries and hit/miss/overflow counters.
func (s *Scheduler) AffinityStats() (entries int, hits, misses, overflows int64) {
	return s.aff.Stats()
}

// AffinityEnabled reports whether conversation stickiness is on.
func (s *Scheduler) AffinityEnabled() bool { return s.aff.Enabled() }

// Resolve maps a requested model name to a route. Pool names are the only
// routable strings: canonical model ids are node attributes, not routing
// keys, and never resolve (DESIGN §5.1).
func (s *Scheduler) Resolve(pool string) (*Route, error) {
	f := s.fleet.Load()
	if p, ok := f.pools[pool]; ok {
		return &Route{PoolName: p.Name, Candidates: p.Nodes}, nil
	}
	return nil, fmt.Errorf("unknown model %q", pool)
}

// ModelInfo is the requestable model entry: the pool name (used as the
// model id in requests) and an optional human-readable display name for UIs.
type ModelInfo struct {
	Name        string
	DisplayName string // empty = use Name
}

// AvailableModels lists requestable models: the bare pool names, in config
// order (DESIGN §5.2), with optional display names.
func (s *Scheduler) AvailableModels() []ModelInfo {
	f := s.fleet.Load()
	out := make([]ModelInfo, 0, len(f.poolOrder))
	for _, name := range f.poolOrder {
		p := f.pools[name]
		out = append(out, ModelInfo{Name: name, DisplayName: p.DisplayName})
	}
	return out
}

// Leased is an acquired slot. Rel must be called exactly once with the
// request's outcome class.
type Leased struct {
	B     *backend.Backend
	Route *Route
	s     *Scheduler
	// Affinity records how this lease was chosen — hit, overflow, miss,
	// queued, or failover — for request logging. QueuedMS is how long the
	// request waited in the queue before this lease was granted.
	Affinity string
	QueuedMS int64
	RID      string // request id recorded on the backend while this lease holds a slot
}

func newLeased(b *backend.Backend, r *Route, s *Scheduler) *Leased {
	return &Leased{B: b, Route: r, s: s}
}

// Rel finishes the request: records the outcome, then either transfers the
// freed slot to the next compatible waiter or returns it to the pool.
func (l *Leased) Rel(class backend.Class, errStr string) {
	l.B.MarkFinished(l.RID, class, errStr)
	// MarkFinished just freed our slot; pass alreadyOwned=true so
	// tryHandoff doesn't re-acquire (which would race other goroutines).
	if !l.s.tryHandoff(l.B, true) {
		l.B.Release()
	}
}

// Acquire gets a slot now, or waits in the queue (hold semantics).
func (s *Scheduler) Acquire(ctx context.Context, r *Route, opts AcquireOpts) (*Leased, error) {
	if l, ok := s.TryAcquire(r, opts); ok {
		return l, nil
	}
	return s.Wait(ctx, r, opts)
}

// TryAcquire returns a lease only if a slot is free right now (never queues).
func (s *Scheduler) TryAcquire(r *Route, opts AcquireOpts) (*Leased, bool) {
	f := s.fleet.Load()
	// Affinity: prefer the remembered backend when it is a candidate,
	// healthy, and free. On overflow the mapping is kept (its cache may
	// free up later) and the request falls through to normal routing.
	//
	// With speed-aware overflow on, a home that is free but *degraded*
	// (congested, or decoding far below its single-user baseline) also
	// yields when a faster free node exists — and the conversation is
	// remapped there so it commits to the fast connection instead of
	// oscillating between homes (2026-12-12). If the faster node is taken
	// by the time the fall-through runs, the degraded home still serves
	// (crawling beats queueing for an agent mid-turn).
	affResult := ""
	remap := false
	var yieldedID string // backend we just yielded; exclude from fall-through
	if opts.AffinityKey != "" {
		if id, ok := s.aff.Get(opts.AffinityKey); ok {
			if b := f.byID[id]; b != nil && s.isCandidate(r, b) && b.Routable() && b.TryAcquire() {
				if f.overflowDegraded && s.degraded(b) && s.betterFree(r, b) {
					b.Release() // hand the slot back; the loop below re-routes
					s.aff.NoteOverflow()
					affResult = "overflow"
					remap = true
					yieldedID = b.ID
				} else {
					s.aff.NoteHit()
					b.MarkStarted(opts.RequestID)
					l := newLeased(b, r, s)
					l.RID = opts.RequestID
					l.Affinity = "hit"
					return l, true
				}
			} else {
				s.aff.NoteOverflow()
				affResult = "overflow"
			}
		}
	}

	for _, b := range s.sorted(f, r.Candidates) {
		if !b.Routable() || b.ID == yieldedID {
			continue
		}
		if b.TryAcquire() {
			if opts.AffinityKey != "" {
				if remap {
					s.aff.Set(opts.AffinityKey, b.ID) // commit to the faster home
				} else {
					s.aff.SetIfAbsent(opts.AffinityKey, b.ID)
				}
				if affResult == "" {
					affResult = "miss"
				}
			}
			b.MarkStarted(opts.RequestID)
			l := newLeased(b, r, s)
			l.RID = opts.RequestID
			l.Affinity = affResult
			return l, true
		}
	}
	return nil, false
}

// degraded reports whether a backend with a free slot is congested
// (inflight/capacity ≥ inflightRatio).
func (s *Scheduler) degraded(b *backend.Backend) bool {
	return degradedFlag(b.Stats(), s.fleet.Load().overflowInflightRatio)
}

// degradedFlag is the pure decision, split out for table tests.
// Degradation is congestion-only: inflight/capacity ≥ ratio.
func degradedFlag(st backend.Stats, inflightRatio float64) bool {
	return st.Capacity > 0 && float64(st.Inflight)/float64(st.Capacity) >= inflightRatio
}

// BackendDegraded reports whether the named backend is currently degraded
// (for /status visibility).
func (s *Scheduler) BackendDegraded(id string) bool {
	b := s.fleet.Load().byID[id]
	if b == nil {
		return false
	}
	return s.degraded(b)
}

// betterFree reports whether some other candidate has higher configured weight
// and a free slot right now. Used by the congestion-aware overflow path to pick
// a yield destination. The slot check is advisory (the fall-through loop acquires
// properly); a race just means the degraded home serves as fallback.
func (s *Scheduler) betterFree(r *Route, b *backend.Backend) bool {
	f := s.fleet.Load()
	bst := b.Stats()
	for _, c := range s.sorted(f, r.Candidates) {
		if c == b || !c.Routable() {
			continue
		}
		cst := c.Stats()
		if cst.Inflight >= cst.Capacity {
			continue
		}
		// Prefer the candidate with higher configured weight (the operator's
		// intent about relative capacity). The degraded check already ensures
		// we only yield when the home is congested or crawling; this picks
		// which idle node to move to. Using measured t/s here would defeat
		// overflow: a slower-but-idle node should still receive traffic over
		// a faster-but-congested one.
		if cst.Weight > bst.Weight {
			return true
		}
	}
	return false
}

// Wait enqueues for a slot (hold semantics): FIFO, bounded depth, bounded
// wait. Returns *QueueError on timeout, overflow, reject mode, or a route
// whose every backend is circuit-open (code "circuit_open" → 503).
func (s *Scheduler) Wait(ctx context.Context, r *Route, opts AcquireOpts) (*Leased, error) {
	f := s.fleet.Load()
	cands := s.sorted(f, r.Candidates)
	if !s.anyRoutableLocked(cands) {
		return nil, &QueueError{Code: "circuit_open",
			Msg: "all backends for this route are circuit-open"}
	}
	if f.queueMode == "reject" {
		return nil, &QueueError{Code: "no_capacity", RetryAfter: f.queueMaxWait,
			Msg: "all backends busy and queue mode is reject"}
	}
	return s.enqueue(ctx, r, cands, opts)
}

// anyRoutableLocked reports whether any candidate may take traffic.
func (s *Scheduler) anyRoutableLocked(cands []*backend.Backend) bool {
	for _, b := range cands {
		if b.Routable() {
			return true
		}
	}
	return false
}

// AnyRoutable reports whether a route has at least one backend that may
// take traffic (used to surface 503 before queueing or streaming).
func (s *Scheduler) AnyRoutable(r *Route) bool {
	return s.anyRoutableLocked(r.Candidates)
}

// TryAcquireNext is TryAcquire for failover: it skips backends in exclude
// and never considers affinity (the failed backend's cache is meaningless
// for this attempt). It never queues.
func (s *Scheduler) TryAcquireNext(r *Route, opts AcquireOpts, exclude map[string]bool) (*Leased, bool) {
	f := s.fleet.Load()
	for _, b := range s.sorted(f, r.Candidates) {
		if exclude[b.ID] || !b.Routable() {
			continue
		}
		if b.TryAcquire() {
			if opts.AffinityKey != "" {
				s.aff.SetIfAbsent(opts.AffinityKey, b.ID)
			}
			b.MarkStarted(opts.RequestID)
			l := newLeased(b, r, s)
			l.RID = opts.RequestID
			l.Affinity = "failover"
			return l, true
		}
	}
	return nil, false
}

// handoffOnRecovery offers a recovered backend's free capacity to queued
// waiters (called from the probe goroutine via SetOnRecovered).
func (s *Scheduler) handoffOnRecovery(b *backend.Backend) {
	// Recovery path: we don't own the token, so tryHandoff will TryAcquire.
	s.tryHandoff(b, false)
}

func (s *Scheduler) enqueue(ctx context.Context, r *Route, cands []*backend.Backend, opts AcquireOpts) (*Leased, error) {
	f := s.fleet.Load()
	s.mu.Lock()
	if len(s.waiters) >= f.queueMaxDepth {
		s.mu.Unlock()
		return nil, &QueueError{Code: "queue_full", RetryAfter: f.queueMaxWait,
			Msg: fmt.Sprintf("queue is full (%d waiters)", f.queueMaxDepth)}
	}
	w := &waiter{
		route:      r,
		candidates: map[string]bool{},
		ch:         make(chan *Leased, 1),
		created:    time.Now(),
		rid:        opts.RequestID,
		expired:    make(chan struct{}),
	}
	for _, b := range cands {
		w.candidates[b.ID] = true
	}
	s.waiters = append(s.waiters, w)
	depth := len(s.waiters)
	s.mu.Unlock()

	if opts.OnQueued != nil {
		opts.OnQueued(depth, depth)
	}

	timer := time.AfterFunc(f.queueMaxWait, func() {
		s.mu.Lock()
		if !w.served {
			s.removeWaiterLocked(w)
			w.expire()
		}
		s.mu.Unlock()
	})
	defer timer.Stop()

	var ticker <-chan time.Time
	if opts.OnQueued != nil {
		tick := time.NewTicker(10 * time.Second)
		defer tick.Stop()
		ticker = tick.C
	}

	// Wait loop: the ticker only reports progress (SSE keep-alives) and
	// loops back — returning here would abandon the waiter in s.waiters
	// with its reaper timer stopped (zombie + lost-slot bug, 2026-12-12).
	for {
		select {
		case l := <-w.ch:
			if l == nil {
				// Reload expired this waiter (its route changed).
				return nil, &QueueError{Code: "fleet_reloaded", RetryAfter: time.Second,
					Msg: "the fleet configuration reloaded; retry the request"}
			}
			l.B.MarkStarted(l.RID)
			return l, nil
		case <-w.expired:
			return nil, &QueueError{Code: "queue_timeout", RetryAfter: time.Second,
				Msg: fmt.Sprintf("waited %s for a free slot", f.queueMaxWait)}
		case <-ctx.Done():
			s.mu.Lock()
			if w.served {
				// Handoff won the race: the token was transferred but the
				// request left — give it back untouched (it was never started).
				l := <-w.ch
				s.mu.Unlock()
				l.B.Release()
				return nil, ctx.Err()
			}
			s.removeWaiterLocked(w)
			s.mu.Unlock()
			return nil, ctx.Err()
		case <-ticker:
			if opts.OnQueued != nil {
				s.mu.Lock()
				depth, pos := len(s.waiters), s.positionLocked(w)
				s.mu.Unlock()
				opts.OnQueued(depth, pos)
			}
			// Keep waiting — do not fall out of the loop.
		}
	}
}

// tryHandoff transfers a backend's just-freed slot to the first compatible
// waiter. True means the token was transferred; the caller must not Release.
// When alreadyOwned is true, the caller has just freed the slot (via
// MarkFinished) and we skip TryAcquire to avoid a race where another
// goroutine grabs it between free and handoff. When false (recovery path),
// we attempt TryAcquire to ensure we actually hold the token.
func (s *Scheduler) tryHandoff(b *backend.Backend, alreadyOwned bool) bool {
	if !b.Routable() {
		return false
	}
	if !alreadyOwned {
		if !b.TryAcquire() {
			return false // someone else got it first
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, w := range s.waiters {
		if w.served || !w.candidates[b.ID] {
			continue
		}
		w.served = true
		s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
		l := newLeased(b, w.route, s)
		l.Affinity = "queued"
		l.QueuedMS = time.Since(w.created).Milliseconds()
		l.RID = w.rid
		w.ch <- l
		return true
	}
	if !alreadyOwned {
		b.Release() // no compatible waiter; give the token back
	}
	return false
}

func (s *Scheduler) removeWaiterLocked(w *waiter) {
	for i, x := range s.waiters {
		if x == w {
			s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
			return
		}
	}
}

func (s *Scheduler) positionLocked(w *waiter) int {
	for i, x := range s.waiters {
		if x == w {
			return i + 1
		}
	}
	return 0
}

func (s *Scheduler) isCandidate(r *Route, b *backend.Backend) bool {
	for _, c := range r.Candidates {
		if c == b {
			return true
		}
	}
	return false
}

// sorted orders candidates by priority (config array position, top = highest),
// then least-inflight among equal-priority nodes, with measured decode speed
// as a tiebreaker. The user controls priority via drag-drop in the admin UI;
// actual throughput still influences routing when priorities are tied.
// The fleet snapshot f provides per-pool priority ranks: since sorted() only
// receives candidates from ONE pool (via Route.Candidates), comparing the
// 0-based index within that pool gives correct cross-pool-independent ordering.
func (s *Scheduler) sorted(f *fleet, cands []*backend.Backend) []*backend.Backend {
	out := append([]*backend.Backend(nil), cands...)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		pa, pb := f.priority[a.ID], f.priority[b.ID]
		if pa != pb {
			return pa < pb // priority order wins
		}
		// Same priority: prefer less loaded.
		if a.Inflight() != b.Inflight() {
			return a.Inflight() < b.Inflight()
		}
		// Still tied: prefer faster decode.
		wa, wb := a.MeasuredWeight(), b.MeasuredWeight()
		return wa > wb
	})
	return out
}
