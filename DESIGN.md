# Harp — Design Document

**Status:** M0–M3 implemented & verified against the live fleet (2026-12-09) · DSH provider wired & effort encoding verified (§11) · **Stack:** Go (single static binary)

> **M0 progress (2026-12-09):** config/scheduler/backend/api implemented; 21 tests
> green (slot invariant, routing, hold, pinning, endpoint failover, cancel
> propagation, degradation gate, model rewrite, API key). Live smoke test:
> real completion served by the Halo via `node-3-bulk` ("2+2" → "4", 0.4 s),
> request to a down Strata node degraded to a clean 502 after its dial
> timeouts. Strata nodes were unreachable at smoke time (`.162`/`.20`/`.40`);
> the passive gate parks them after 3 transport failures.

> **M1 progress (2026-12-09):** SSE streaming relay (per-chunk model
> rewrite, `stream_options.include_usage` injection), FIFO queue with depth
> cap / `max_wait` / `429 + Retry-After`, `: queued` keep-alive comments,
> and fingerprint/session-id affinity (bounded LRU, 2 h TTL, hit/overflow
> counters) implemented; 31 tests green. Live: 7 concurrent streams against
> Halo's 5 slots → 5 admitted, 2 queued with keep-alives, all canceled
> cleanly (`errors=0`, no degradation — client disconnects are now
> `ClassClient`, neutral to the gate, after live testing showed cancels
> were wrongly tripping it); real SSE completion streamed through; the
> server accepts `stream_options` and returns usage in the final chunk.
>
> **Live-server observations (feed M2):** the Halo server thinks by default
> (`reasoning_content` chunks; a 16-token budget is fully consumed by
> reasoning → `finish_reason: length` — this is what effort levels fix),
> persists a component/KV cache (`cache_persist`, `cache_hit`,
> `cache_common_prefix_tokens` — validates the affinity premise; tiny
> prompts miss with `no_compatible_boundary`), and runs its own internal
> request queue (`queue_ms`, `client_queue_depth_at_submit`) on top of our
> admission limit. Strata nodes (`.162`/`.20`/`.40`) still unreachable.

> **DSH wiring (2026-12-09, §11):** `Harp` provider registered in the
> Desktop profile (pool + 3 aliases, `off: none` effort spelling); the Halo
> node's effort encoding verified by probe — `reasoning_effort: "none"`
> disables thinking, levels gradate natively, top-level `enable_thinking` is
> ignored. Per-call subagent route selection enabled via the
> `subagent-model-selection-settings` opt-in (new sessions). Subagent fleet
> defaults deferred to M2 (preset-edit mechanics + dead-node routing risk).

> **M3 progress (2026-12-09):** `/metrics` (Prometheus text format from a
> dependency-free registry — §10), `/status` decode-t/s, per-request log
> enrichment (affinity result, queue wait, tokens, t/s, duration), and a
> load & failure suite: slot invariant under 24-way concurrency,
> cancel-under-load slot freeing, backend kill → failover → park →
> **auto-recovery on the same address** (`Kill`/`Revive` fakes), and
> `/status`+`/metrics` correctness under load. 50 tests green. Live
> mixed-fleet check: node-1 **back up** (Ethernet `.162`; WiFi `.20`
> still dark — multi-endpoint probing covers it), node-2 parked by
> probes, pool traffic flowing; effort passthrough re-verified on
> node-1 (`none` → 0 reasoning tokens, `high` → gradated), so the
> defensive `none` compat map is retired (§7.5). Also: **endpoint
> stickiness** — dual-address nodes (one NIC connected at a time) prefer
> the last address that answered, so a NIC switch costs one slow request
> instead of a connect-timeout stall on every request (§9).

> **Routing model change (2026-12-12):** pool participation is now
> **implicit** and reservations live on the backend definition. A backend
> with an `alias` field is reserved for that name only and never joins a
> pool (hard reservation — e.g. a node running a slower/different model
> dedicated to one work role); a backend without one automatically joins
> the pool of each model it serves. The top-level `aliases:` section and
> the pool `backends:` list are **removed**; `pools:` optionally lends a
> caller-facing name to a model's pool (the model id always resolves too).
> Config format migrated in place; the DSH provider's per-node model
> entries (`node-1`, `node-2`, `node-3-bulk`) no longer resolve — they
> were plain pins, and pins now mean reservations. They were removed from
> the DSH profile in the same-day cleanup, alongside dead direct routes
> (route-395, route-wired, route-mini); direct routes now cover
> node-1 per NIC (route-main / route-qwen), node-3 (route-halo), and
> the pool (Harp/qwen-pool), all with `off: none` effort spelling.

> **Special effort (2026-12-12):** backend definitions accept an `effort:`
> field (`none|low|medium|high|xhigh`). When set, the proxy stamps that
> `reasoning_effort` onto every request routed to that backend, overriding
> whatever the caller sent — a special's thinking level is part of its
> reservation (e.g. a dedicated deep-reasoning node always runs `high`,
> regardless of worker settings). Applied inside `Backend.Translate` before
> the `compat.thinking` map, so the map translates the forced value; the
> field is also injected when the caller sent no effort at all. Pool
> backends normally omit it (passthrough). `/status` reports `force_effort`
> when a backend has one.

> **Routing-model redesign (approved 2026-12-18, implemented 2026-12-19):**
> pools become the **only** routing primitive. The implicit-pool +
> backend-alias "special" model is replaced by fully self-contained pools: each
> pool is a caller-facing `name` plus its own inline `nodes`, each node fully
> specified (name, model, effort, uri, capacity, compat). A former "special" is
> now just a **one-node pool**; nodes may be duplicated across pools (each copy
> an independent backend with its own slots). Effort lives on the node. Pools
> **may group nodes serving different models** (retiring the old single-model
> non-goal). Rationale + full schema: `PROPOSAL-pools-routing.md`; revised §2,
> §4, §5.1, §5.2, §6.2, §9 below.

A smart proxy that pools several OpenAI-compatible inference nodes behind one
endpoint, so a harness like DeepSeek Harness (DSH) can run many subagents in
parallel without oversubscribing any node — and without throwing away the
prompt-cache speedups that make agent loops fast.

---

## 1. Goals

1. **One endpoint, many nodes.** DSH (or anything else) points at Harp
   instead of individual machines; the proxy spreads requests across all of
   them.
2. **Respect hard concurrency limits.** Each node advertises how many
   simultaneous jobs it accepts (1, 1, 4–6 in the current fleet). The proxy
   never exceeds them; excess work queues instead of degrading every job.
3. **Maximize KV/prompt-cache reuse.** Agent conversations resend the same
   large prefix (system prompt + tools + history) on every turn. The proxy
   sticky-routes a conversation to the node that already holds its cache.
4. **Keep agents resilient.** Client disconnects cancel upstream work (freeing
   the slot and the GPU), dead nodes are detected and excluded, and pooled
   requests fail over before any output has been produced.
5. **Be observable.** Per-node inflight/queue/throughput at a glance.
6. **Be easy to edit by hand and by GUI.** Routing is self-contained pools of
   fixed-field nodes (§9) — no hidden cross-references to explain, so an
   editor-style GUI can render each pool as a standalone card and show every
   node's name, IP, and health at a glance.

## 2. Non-goals

- Not a model *quality* router — requests are routed to a pool by capacity,
  not by ranking one model above another. (A pool **may** group nodes serving
  *different* models — e.g. a `draft` pool of small fast models — but the proxy
  doesn't judge quality; the operator decides what lands in a pool.)
- Not a billing/quotas/multi-tenant system (single optional API key is enough).
- Not smarter than the backends at batching — if a backend serializes jobs
  internally, the proxy mirrors that limit rather than fighting it.
- No GPU scheduling, no model loading/unloading, no hot-swap of models.

## 3. System context

```
┌────────────────────────────┐
│ DeepSeek Harness           │
│  lead agent + N subagents  │   OpenAI Chat Completions (SSE + JSON)
└─────────────┬──────────────┘
              │  http://<proxy>:8787/v1
              ▼
┌─────────────────────────────────────────────────────────┐
│ Harp                                              │
│  ┌──────────┐  ┌────────────┐  ┌─────────────────────┐  │
│  │ HTTP API │→ │ Scheduler  │→ │ Backend clients     │  │
│  │ /v1/...  │  │ slots+queue│  │ health, translate   │  │
│  └──────────┘  │ + affinity │  └─────────────────────┘  │
│                └────────────┘                           │
│  metrics / status / logs                               │
└───┬─────────────────┬─────────────────────┬────────────┘
    ▼                 ▼                     ▼
 node-1           node-2               node-3
 3090 · 1 slot      3090 · 1 slot      Strix Halo · 4–6 slots
 175 t/s            175 t/s            100 t/s/job
```

## 4. Core concepts

| Concept | Definition |
|---|---|
| **Pool** | A caller-facing `name` plus a list of inline `nodes` (one or more). Requests naming the pool are scheduled across its nodes' free slots. A pool's nodes **may serve different models**. |
| **Node** | One fully-specified server *within a pool*: `name`, `model`, `base_urls`, `max_concurrency`, `weight`, optional `effort` / `compat` / `api_key` / `enabled`. At runtime each node definition becomes a **backend** instance. |
| **Backend** | The runtime instance created from a pool's node definition: address(s), slots, health state. Used interchangeably with "node" elsewhere in this doc. |
| **Slot** | The admission unit. A request holds one slot on one backend from dispatch until the response completes (stream end or full body). `inflight < max_concurrency` is a hard invariant **per backend instance**. |
| **Affinity key** | A stable hash identifying a conversation. Used to prefer the backend that likely holds this conversation's prompt cache (scoped within a pool). |

A former "special" (a backend reserved for one name via `alias`) is now simply
a **one-node pool**. There are no backend aliases, no pinned requests, and no
implicit pool membership — what the config lists is exactly what runs.

## 5. API surface

Everything DSH needs lives under `/v1`; operational endpoints sit beside it.

| Endpoint | Method | Purpose |
|---|---|---|
| `/v1/chat/completions` | POST | The only inference path. Streaming (`stream: true`, SSE) and non-streaming. |
| `/v1/models` | GET | OpenAI-shaped model list → enables DSH "Fetch available models" discovery. |
| `/health` | GET | Proxy's own liveness (always 200 unless the process is dying). |
| `/status` | GET | Human/machine-readable JSON: backends, inflight, queue, circuit state, recent t/s. |
| `/metrics` | GET | Prometheus text format. |

### 5.1 Model name resolution

The proxy exposes **one** flavor of name: the **pool name**.

1. **Pool name** — an exact match against a declared pool's `name`. Scheduled
   across that pool's healthy nodes with a free slot. This is the name DSH
   sessions (and any client) use; subagents sharing a pool name share the fleet
   automatically.

Canonical model ids do **not** resolve — they are node attributes, not routing
keys. Unknown model → `404` with an OpenAI-shaped error listing available pool
names.

Responses echo the *requested* pool name (so DSH session logs and model
defaults stay consistent regardless of which node actually served the request).

### 5.2 `/v1/models` payload

```json
{
  "object": "list",
  "data": [
    { "id": "deepseek", "object": "model", "owned_by": "Harp" },
    { "id": "qwen",     "object": "model", "owned_by": "Harp" },
    { "id": "draft",    "object": "model", "owned_by": "Harp" }
  ]
}
```

The list is exactly the declared pool names. Context window / max output are
**not** exposed here — DSH declares them in its own provider config (resolved
Q4), so bare pool names suffice.

## 6. Scheduling

### 6.1 Admission

Each backend has a buffered channel (or counting semaphore) of size
`max_concurrency`. Dispatch = acquire. Release happens exactly once, via
`defer`, when the handler finishes — including on client disconnect and
upstream error, so a canceled agent always frees its slot.

### 6.2 Routing decision order

Every request names a pool. For a request to pool **P**, in order:

1. **Health filter** — drop nodes whose circuit is open.
2. **Affinity preference** — if the conversation's affinity key maps to a
   still-healthy node *in P* with a free slot, use it. This is the cache-hit
   path and the common case for ongoing conversations.
3. **Priority-ordered routing** — among nodes with a free slot, pick by
   config-array position (top = highest priority), then least-inflight among
   equal-priority nodes, with measured decode t/s as a tiebreaker. Users control
   priority via drag-drop in the admin UI; actual throughput influences routing
   when priorities are tied.
4. **Queue or reject** — see §6.4.

A **single-node pool** (a former "special") is just a pool whose candidate set
has one member: steps 2–3 are trivial and there is no failover target — it goes
straight to that node's semaphore. The old pinned/pooled `Kind` distinction
collapses into "a pool with N nodes."

### 6.3 Affinity key derivation

OpenAI Chat Completions carries no session id, so the proxy derives one:

1. If the client sends `X-Session-Id` (or `x-Harp-session`), use it.
   (DSH does not send this today; harmless if absent, exact if a future
   client adds it.)
2. Otherwise fingerprint the conversation: hash of
   `sha256(system prompt bytes ‖ first user message bytes ‖ tool list ids)`.
   Stable across turns of the same conversation (prefix grows, but system +
   first user message don't), distinct between different subagents even when
   they share the same system prompt.
3. No messages at all → no affinity, plain least-inflight.

The affinity map is an LRU (bounded, default 4096 entries, TTL 2 h idle) so
long-running proxies don't leak memory. Affinity is a **preference**: if the
target is saturated and the queue-hold for it isn't configured, the request
overflows to step 3 and simply loses its cache hit. Correctness never depends
on affinity.

> Note: affinity targets a *node*, not a llama.cpp slot inside it. With
> `max_concurrency: 1` nodes that's the whole cache anyway; on the Halo the
> backend's own slot scheduler decides which KV slot gets the prefix.

> **Congestion-aware overflow (2026-12-12, updated 2026-12-19).** Stickiness alone produced a visible
> imbalance in real multi-agent work: agents that started on the Halo (when
> the 3090s were busy) stayed pinned there by affinity while the 3090s sat
> idle — and the Halo's per-stream decode collapses from ~110 t/s to 4–50 t/s
> at 2–3 concurrent streams, so those agents crawled for minutes per turn
> (`19d74471`: 31,783 tokens in 414 s) next to a fast node doing nothing.
> Capacity-gated overflow never rescued them: the Halo had free *slots*, it
> was just slow. So overflow now triggers on **congestion**: a home backend
> that is congested (`inflight/capacity ≥ inflight_ratio`) yields to a faster
> free node, and the conversation is **remapped** there — committing to the fast
> connection instead of oscillating. If the fast node is taken by the time
> routing runs, the degraded home still serves (crawling beats queueing for
> an agent mid-turn). The trade is one cold prefill on the move against
> minutes of saved decode per turn; opt-in via
> `affinity.overflow_when_degraded` (default off). The speed-based degradation
> check (`single_user_tps`/`tps_ratio`) was removed in favour of congestion-only;
> measured decode t/s is available for future speed-aware routing.

### 6.4 Queueing and backpressure

When no backend has a free slot:

- **Hold mode (default):** the request waits in a FIFO queue up to
  `queue.max_wait` (default 60 s). While queued:
  - streaming requests receive SSE comment lines (`: queued, position 3/64`)
    as keep-alives — they also keep intermediate proxies from timing out;
  - non-streaming requests simply wait (their client timeout applies).
  On timeout → `429` with `Retry-After: <seconds>` and an OpenAI-shaped error.
- **Reject mode (`queue.mode: reject`):** immediate `429` + `Retry-After`.
  Use when the caller is known to retry patiently.
- Queue depth is capped (`queue.max_depth`, default 64); beyond that, instant
  `429`. `503` is reserved for "every backend circuit-open".

Fairness: strict FIFO. (Priority classes and token-aware ordering are
deliberately out of scope for v1 — see §12.)

Hold is the default (operator-confirmed 2026-12-09) because DSH subagent
turns are long-lived: a wait of a few seconds inside a turn is far cheaper
than surfacing an error that might fail the whole subagent run. Reject mode
suits callers that manage their own patient retry loops.

> **The queue wait is a loop, not a one-shot select (fix 2026-12-12).**
> The first implementation fell out of the wait select when the 10 s
> keep-alive ticker fired: the waiter returned `context.Canceled`, was
> left in the queue with its reaper timer stopped (an immortal zombie),
> and a freed slot handed to such a zombie leaked its semaphore token
> forever. Under multi-agent load the tokens drained and the whole pool
> froze — every request queued behind zombies with `inflight=0`. The wait
> is now a loop (the ticker only reports progress), and
> `TestQueuedStreamSurvivesKeepaliveTick` reproduces the freeze against
> the old code path. Only *queued streaming* requests were affected
> (keep-alives are stream-only), and the queue had never been exercised
> before multi-agent load — which is why M1–M3 testing missed it.

### 6.5 What the scheduler does *not* do

- No preemption: a running generation is never killed to admit another.
- No global throughput accounting across heterogeneous prefill speeds
  (weights are static config values; measured t/s feeds `/status` and
  optionally re-weights — see §12).

## 7. Request lifecycle & translation

```
client request
  → parse & validate (OpenAI shape)
  → resolve pool name
  → derive affinity key
  → acquire slot (maybe after queue wait)
  → translate request for target backend   (§7.2)
  → forward (context-cancellable)
  → relay response, measure t/s            (§7.3)
  → release slot, record metrics
```

### 7.1 Cancellation

The upstream request uses the client request's context. Client disconnect →
context canceled → upstream HTTP request aborted → backend stops generating →
slot released. This is critical for agent workloads where turns get canceled
constantly; without it, canceled agents would keep burning GPU slots.

### 7.2 Per-backend request translation

DSH/pi-ai sends OpenAI-shaped requests; llama.cpp-style servers differ in
details. The proxy owns a per-backend `compat` block and normalizes on the
way out (and back on the way in):

| Concern | OpenAI shape | Typical llama.cpp shape |
|---|---|---|
| Output cap | `max_completion_tokens` | `max_tokens` |
| System role | `developer` (for reasoning models) | `system` |
| Thinking control | `reasoning_effort: off\|low\|high\|xhigh` | backend-specific patch, config-driven (§7.5) |

Compat per backend: `maxTokensField`, `supportsDeveloperRole`, and the
`thinking` effort map (§7.5). The proxy applies the *same* corrections DSH's own
`compat` switches would — but centrally, so DSH config stays minimal and the
fixes travel with the proxy. Unknown fields pass through untouched
(best-effort passthrough: never break a request the backend already accepts).

### 7.3 Streaming relay

- SSE is relayed chunk-by-chunk, unmodified except for the queued-keep-alive
  comments while waiting and an optional terminal `data: [DONE]`.
- The proxy injects `stream_options: {include_usage: true}` when the backend
  supports it (compat flag), so token counts and measured t/s are accurate.
- Errors mid-stream: once the first content chunk has been forwarded, the
  proxy cannot retract it — it terminates the stream with an SSE error event
  and logs. Before the first chunk, failover/retry applies (§8.2).

### 7.4 Non-streaming

Buffered fully; safe to retry on any failure before a response byte is
written to the client.

### 7.5 Thinking levels (none / low / medium / high / xhigh)

The fleet model **thinks by default**, and the effort vocabulary is
`none / low / medium / high / xhigh`, selectable per agent. Wiring:

- **DSH side:** the provider's model declares `reasoningEfforts` (§11.1),
  which puts an **Effort** menu in the model picker (session default) — and
  the subagent tool's `reasoning_effort` parameter lets the lead agent give
  *each subagent* its own level. `none` is the explicit API spelling for "no
  thinking" (not empty), so the proxy can tell "agent chose no thinking" from
  "agent chose nothing".
- **Proxy side:** each level maps to a per-backend request patch
  (`compat.thinking`, §9). Because the backend thinks by default, `none`
  must actively *disable* thinking; `low/medium/high/xhigh` encode intensity in
  whatever dialect the server accepts.
- A request with **no** `reasoning_effort` gets no patch → the backend's
  default (thinking) applies, unchanged.
- Wire encoding status: **Halo verified native** (probed through the proxy,
  2026-12-09: `reasoning_effort: "none"` → 0 reasoning tokens, levels
  gradate; top-level `enable_thinking` is ignored) → node-3 runs with **no
  thinking map** (passthrough). **Strata-1 verified native the same day**
  once the node powered back up (`none` → 0 reasoning tokens, `high` →
  gradated — probed directly and through the proxy) → its defensive
  `chat_template_kwargs` map is retired; node-2 carries the same
  map-free compat pending a re-verify when it's up. Finalizing a dialect
  needs no code change — it's pure config.

## 8. Health, failures, retries

### 8.1 Active + passive health

- **Active:** every `health.interval` (15 s), probe `GET /health` if the
  backend declares one, else `GET /v1/models`, else plain TCP dial. Timeout
  3 s. Two consecutive probe failures → circuit **open**.
- **Passive:** request-level failures (dial error, 5xx, timeout) count
  toward the same breaker (threshold 3 in a 30 s window).
- **Open** → backend excluded from routing and `/v1/models`-driven capacity
  reports. After `health.cooldown` (30 s) → **half-open**: one probe request
  is allowed through; success closes, failure re-opens.
- A backend that is merely *slow* stays in rotation (it's still capacity).

> **M2 implementation notes (2026-12-09).**
> - *Thresholds resolved:* the sketch's single `fail_threshold: 3` is split
>   into `probe_threshold: 2` (the §8.1 text above) and
>   `request_threshold: 3` (the passive row); both default in config.
> - *Window semantics:* "3 in a 30 s window" is implemented as a
>   consecutive-failure streak reset by any success — with cooldown 30 s the
>   difference is negligible and the streak is observable in `/status`
>   (`probe_fails`, `req_fails`).
> - *Multi-endpoint probing:* probes walk **every** endpoint of a backend
>   (the list is fallback paths to the same machine — one healthy path means
>   up), so node-1's WiFi fallback can't be falsely parked when only its
>   Ethernet port is dark. 2xx anywhere → up; a non-404 error status → down;
>   all-404 endpoints → TCP liveness dial; all-dial-fail → down.
> - *Half-open* admits **probes only**; client traffic stays out until the
>   trial probe succeeds. A backend recovering while requests are queued
>   hands its freed capacity straight to the FIFO waiter.
> - *Error mapping:* a route with every backend parked answers **503
>   `circuit_open`** immediately (no queueing, no SSE commit); a pinned
>   route to a parked backend answers **502 `circuit_open`** without
>   burning a dial timeout. 429 stays reserved for queue outcomes.
> - `ClassServer` (5xx) now feeds the breaker — M0 only counted transport
>   failures, so a backend answering endless 500s was never parked.

### 8.2 Retry & failover (pooled requests only)

| Failure point | Action |
|---|---|
| Dial/connect error, before any backend byte | Try next eligible backend, up to `retry.max_attempts` (default 2 total). |
| Backend 5xx / 408 before first response byte | Same as above. |
| Backend 4xx (except 408/429) | Return to client as-is (caller's fault; retrying elsewhere won't help). |
| Backend 429 | Do **not** retry blindly; re-queue or surface `Retry-After`. |
| Mid-stream failure (streaming) | No retry; terminate stream with error event (§7.3). |
| Non-streaming failure before body written | Retry on another backend. |

All requests fail over across the pool's candidates (no pinned/reserved nodes);
a single-node pool has no failover target and surfaces errors immediately.

> **Budget sizing (2026-12-09):** set `retry.max_attempts` to the number
> of pool candidates — the budget must be able to exhaust every backend,
> or weight-ordered failover can die on two dark nodes while a healthy
> one sits untried (observed live: 2-of-3 fleet dark, budget 2 → 502
> with node-3 up). Dark-NIC windows still burn a connect timeout per dead
> attempt; the levers for that are the probe interval and connect
> timeout (M4 tuning), not the budget.

### 8.3 Timeouts

- `backend.connect_timeout` (default 5 s), per-request `deadline`
  (default 0 = none; agents usually want none, but a max guards leaks),
  `queue.max_wait` (§6.4), health probe timeout (§8.1).

## 9. Configuration

Single YAML file (`Harp.yaml`), validated at startup. Configuration
changes are applied through the **admin plane** (`127.0.0.1:8788`), which
mutates an in-memory draft and hot-reloads the live fleet immediately. Nothing
touches disk until explicit Save & Reload. Reload updates nodes/weights/compat
**without dropping in-flight requests**; changing `max_concurrency` downward
only takes effect at the next acquire.

**Pools are the only routing primitive.** Each pool is a caller-facing `name`
plus its own inline `nodes`; each node is fully specified. There is no separate
`backends:` list, no `alias`, and no implicit membership — a node belongs to
exactly the pools that list it, and a node used by two pools is written twice
(each copy an independent backend with its own slots).

```yaml
listen: "0.0.0.0:8787"
api_key: ""                      # no keys on the LAN today; optional Bearer
                                 # check stays supported for later

defaults:
  connect_timeout: 5s
  queue:
    mode: hold                   # FIFO hold up to max_wait, then 429 + Retry-After
    max_wait: 60s
    max_depth: 64
  health:                        # active probes + circuit breaker (§8.1)
    interval: 15s
    timeout: 3s
    probe_threshold: 2           # consecutive probe failures → circuit open
    request_threshold: 3         # consecutive request failures → circuit open
    cooldown: 30s
  retry:
    max_attempts: 3              # == fleet size: exhaust every candidate

affinity:                        # conversation → node stickiness (KV-cache reuse)
  enabled: true
  ttl: 2h
  max_entries: 4096
  overflow_when_degraded:        # yield a congested home for a free fast node (§6.3)
    enabled: true
    inflight_ratio: 0.5

pools:
  # A former "special" is now just a one-node pool.
  - name: deepseek
    nodes:
      - name: node-1
        model: deepseek-v4.1-flash-1214   # canonical id sent on the wire
        base_urls:                        # tried in order; fail over on dial errors
          - "http://192.0.2.20:8080/v1"    # WiFi (currently connected)
          - "http://192.0.2.162:8080/v1"   # Ethernet
        max_concurrency: 1
        weight: 175
        effort: medium                    # stamped on every deepseek request
        compat:
          maxTokensField: max_tokens
          supportsDeveloperRole: false

  # The workhorse pool.
  - name: qwen
    nodes:
      - name: node-2
        model: qwen4-35b-a3b
        base_urls: ["http://192.0.2.40:8080/v1"]
        max_concurrency: 1
        weight: 175
        compat: { maxTokensField: max_tokens, supportsDeveloperRole: false }
      - name: node-3
        model: qwen4-35b-a3b
        base_urls: ["http://192.0.2.36:8080/v1"]
        max_concurrency: 5           # configurable; observed 4–6, start at 5
        weight: 100
        compat: { maxTokensField: max_tokens, supportsDeveloperRole: false }

  # Heterogeneous pool: nodes may serve different models.
  - name: draft
    nodes:
      - name: draft-a
        model: <small-fast-model>
        base_urls: ["http://192.0.2.x:8080/v1"]
        max_concurrency: 4
        weight: 300
        compat: { maxTokensField: max_tokens, supportsDeveloperRole: false }
```

> **Migration (completed 2026-12-19):** the live `configs/Harp.yaml`
> uses the pool-only schema. Historical mapping (for reference): each alias
> backend → a one-node pool named after the alias; each model's implicit pool →
> a named pool of its alias-free backends; backend `models`/`alias_model` → the
> node's `model`. See `PROPOSAL-pools-routing.md` §9.

Notes:

- `node-3.max_concurrency: 5` is a deliberate middle of the stated 4–6 range;
  oversubscribing the Halo degrades *all* its jobs, so the safe sustainable
  number is the right default. Tune from measured `/status` data.
- **Capacity is per node instance.** A node duplicated into two pools is two
  independent backends; if both saturate their copies, the physical box can be
  oversubscribed. That is the operator's call — size each copy's
  `max_concurrency` so the total stays within what the box truly handles.
- `base_urls` is a list of addresses for the same machine; the proxy tries
  the **last address that answered** first, then the rest in configured
  order, and a connection-level failure on one endpoint falls through to
  the next before the request counts against the backend. node-1 lives
  at two addresses (Ethernet `.162`, WiFi `.20`) of which **only one NIC
  is connected at a time**: requests and probes both record the winner as
  last-good, so traffic follows the active address and a NIC switch costs
  at most one slow request plus re-discovery within one probe interval. A
  single `base_url` string is still accepted. Endpoints may be given with
  or without the trailing `/v1`; the proxy normalizes and appends
  `/chat/completions`, `/models`, etc.
- All nodes run 256k context and the same server build, so the `compat`
  block shown is the shared starting point — per-node overrides remain
  possible. `node-1`/`node-2` are swappable labels for the two 3090 nodes.
- No API keys anywhere on the LAN today; `api_key` stays optional for later.

> **Key storage posture (2026-12-19):** a node's `api_key`, when set via the
> admin UI's Replace-key flow and saved, is written **in plaintext to the config
> file on disk** (`configs/harp.yaml`) — there is no encryption at rest. The
> status feed never returns the value, only a `has_api_key` boolean (the
> original `/status` key leak was fixed the same day), so keys are not exposed
> over the network. Plaintext-at-rest is accepted for this LAN-only homelab: the
> runtime floor is inherent — the proxy must hold the key in memory to send it —
> and the practical at-rest risks (an accidental git commit, a copied config)
> are handled by keeping keys out of committed config. If at-rest protection is
> ever required, env-var references (`api_key_env: NAME`) are the minimal
> upgrade: the config holds a reference, the secret lives in the environment.

## 10. Observability

### `/status` (JSON, sketch)

```json
{
  "uptime_s": 3600,
  "queue": { "depth": 2, "waiters": 2, "oldest_wait_s": 4.1 },
  "backends": [
    { "id": "node-1", "state": "closed", "inflight": 1, "capacity": 1,
      "requests_total": 412, "errors_total": 3,
      "avg_decode_tps": 173.2, "inflight_ids": ["d0492919bc564aa3"],
      "last_error": null },
    { "id": "node-3", "state": "closed", "inflight": 3, "capacity": 5, "...": "..." }
  ],
  "affinity": { "entries": 17, "hits": 380, "misses": 41 }
}
```

### Prometheus `/metrics`

`Harp_backend_inflight{backend}`, `Harp_backend_state{backend}`,
`Harp_queue_depth`, `Harp_requests_total{backend,model,stream}`,
`Harp_request_duration_seconds`, `Harp_decode_tps`,
`Harp_affinity_hits_total{result="hit|miss|overflow"}`.

> **Implemented (M3, 2026-12-09; updated 2026-12-19):** `/metrics` serves the families above
> from a dependency-free registry (`internal/metrics`, text format 0.0.4):
> pushed counters/histograms recorded per request by a middleware (labels:
> model, backend, stream, outcome, status) plus pull-sampled gauges
> rendered at scrape time from scheduler/backend state (inflight, circuit
> state, open-until, queue depth/oldest wait, affinity outcomes, decode
> t/s, uptime). `decode_tps` is a per-backend EMA (α = 0.3, ~3 sample window) of
> completion-tokens over wall time from forward start — includes prefill,
> the best proxy-side approximation; true decode speed needs server-side
> timing. Prefill t/s tracking was removed (2026-12-19): the proxy-side
> estimate read far from reality and misled routing. The status feed now
> exposes `inflight_ids` per backend — the request ids in flight, greppable
> in the log to follow a job. Node rows carry `has_api_key`
> (boolean), never the key value, so `/status` stays safe on the unauthenticated
> LAN port; keys are set write-only via the admin Replace-key flow (2026-12-19).
> The sketch's
> configurable `metrics:` paths are fixed routes (`/status`, `/metrics`)
> for now.

### Logs

Structured (slog, JSON), one line per request: id, model, routed backend,
affinity hit/miss, queue wait, tokens, t/s, outcome. Request ids echoed in
error bodies for cross-referencing.

> **Implemented (M3):** the terminal `chat completion` / `chat stream` log
> line carries all of the above (plus endpoint, duration, inflight), with
> `affinity` ∈ hit/overflow/miss/queued/failover and `queued_ms` from the
> scheduler's lease.

## 11. DSH integration

Wired and verified against the installed Desktop profile (2026-12-09).

### 11.1 Provider registration (done)

`C:\Users\muffi\.dsh\profiles\desktop\cordis.patch.yml` declares an
`Harp` provider under `llm-pi-ai`:

- `baseURL: http://127.0.0.1:8787/v1`, `api: openai-completions`, no
  `apiKeyEnv` (the proxy runs keyless on the LAN; DSH tolerates the absent
  credential exactly as it does for the other local routes).
- Models: `qwen-pool` (scheduled route) plus the `node-1`, `node-2`,
  `node-3-bulk` aliases (pinning), each `contextWindow: 262144` and
  `reasoningEfforts: {off: none, low: low, high: high, xhigh: xhigh}`.
- Route compat: `supportsReasoningEffort: true`, `supportsDeveloperRole:
  false`, `maxTokensField: max_tokens`, `supportsUsageInStreaming: true`.
  No `thinkingFormat` is declared — the default openai format is the correct
  one for this fleet (below).

**Effort wire encoding — verified against the live Halo node** (single-field
probes through the proxy, 2026-12-09):

| Wire field | Result |
|---|---|
| `reasoning_effort: "none"` | thinking disabled (0 reasoning tokens) |
| `reasoning_effort: "low"` | thinking on, gradated (20 reasoning tokens) |
| top-level `enable_thinking: false` | **ignored** — server thinks anyway |
| `chat_template_kwargs: {enable_thinking: false}` | thinking disabled (fallback mechanism) |

Consequences:

- The fleet speaks OpenAI-style `reasoning_effort`; the `qwen` compat
  format's top-level `enable_thinking` boolean is ignored by the server, so
  no `thinkingFormat` is declared. `off: none` both disables thinking on
  explicit selection and acts as the unset-effort fallback spelling.
- The openai format maps "off selected" and "no effort selected" to the same
  `off:` spelling; in practice unset is rare (the parent default is `high`
  and subagents inherit effort), but per-backend translation (§7.5) remains
  M2 work — including verifying the gpu nodes' encoding (unknown server
  build) and any backend that needs the `chat_template_kwargs` nesting.
- The pre-existing direct providers (`route-halo` etc.) still declare
  `off: null`, which makes "off" a no-op on those routes (nothing sent →
  server default → thinking on). Switching them to `off: none` is a
  one-word-per-provider opt-in.

### 11.2 Subagent routing and the session opt-in

Per-call child route selection (`subagent(provider, model,
reasoning_effort)`) is gated by a per-session model-selection policy: without
a recorded policy, explicit selection is limited to the parent route. The
policy is recorded at session creation from the user setting
`subagent-model-selection-settings` (`enabled` + `allowedModels`); subagents
inherit their parent's policy.

- **Wired:** the patch file enables that setting with the four `Harp`
  routes plus `route-halo/qwen4-35b-a3b` (status quo stays explicitly
  selectable). New top-level sessions pick it up; sessions created before
  the change keep parent-route-only selection. Revoke via Settings →
  Subagents; the GUI document overrides the patch-file base.
- **Subagent fleet defaults deferred to M2.** The tool instance's
  `agentOptions` (child provider/model/effort defaults; trusted config, so
  it bypasses the per-session policy) can only be set by restating a whole
  plugin list — id-targeted patch entries reach the inert base-layer row,
  not the copy the preset mounts; the supported edit is a wholesale override
  of `preset-standard`'s `config.plugins` (138 lines incl. `!!js`
  expressions) or a new preset bundle. A pool default also risks routing
  children onto dead gpu nodes until M2's health probe lands (§11.3).

Composition findings worth remembering:

- Patch `config` replaces wholesale, never deep-merges — restate every field
  a row needs.
- Preset-nested rows are not patch-addressable by id; `preset-standard` is
  a single top-level row, and its nested declarations are what actually
  mount.
- `provider.agentRouteDefaults` is read by the subagent tool but no bundled
  subagent provider implements it — an extension point, not a config
  surface.

### 11.3 Failure behavior from DSH's side

DSH sees one healthy OpenAI endpoint. Node failures are absorbed by the
breaker + failover (§8); total fleet outage surfaces as 503/429, which DSH
reports like any provider error.

**Observed gap (closed by M2):** with node-1 unreachable and no active
probe, the scheduler's equal-score fairness kept selecting it — two failed
pool requests, each burning a 5 s dial timeout per endpoint (10 s for
node-1's Ethernet+WiFi pair) before the passive gate (3 request-level
`ClassTransport` errors) parked it for 30 s. **M2 closes this at the front
door:** active probes park a dead backend within ~2 intervals with zero
client traffic, and pooled requests fail over before any byte is committed.
Live verification (2026-12-09): node-1/node-2 parked by probes alone
(`req_fails=0`), a pool request then completed **in 0.3 s via node-3**;
pinned `node-3-bulk` with `reasoning_effort: none` answered in 0.1 s with a
3-token completion (thinking off, passthrough verified).

## 12. Future work (explicitly out of v1)

- Token-aware queue ordering (estimate prefill seconds; shortest-expected-first).
- Adaptive weights from measured t/s instead of static config.
- Web dashboard (the `/status` JSON is the data source).
- Admin API: drain/disable a backend at runtime (useful before maintenance).
- Multi-model pools and per-model routing rules.
- OpenAI Responses API (`/v1/responses`) passthrough, if a DSH profile ever
  selects `openai-responses` against the proxy.

## 13. Answers received (2026-12-09) & remaining unknowns

Confirmed by the operator:

1. Backends are addressed by base URI including `/v1`, specified per backend
   in the yaml: node-1 `http://192.0.2.162:8080/v1` (WiFi fallback
   `http://192.0.2.20:8080/v1`), node-2 `http://192.0.2.40:8080/v1`,
   Halo `http://192.0.2.36:8080/v1`.
2. All nodes run **256k context** → model config reports
   `contextWindow: 262144`.
3. The model **thinks by default**; effort vocabulary `off/low/high/xhigh`,
   individually selectable per agent (§7.5, §11.2).
4. **No API keys** — LAN only. Optional key support remains in the design.
5. `node-3.max_concurrency` is configurable in yaml; **start at 5**.
6. **Queue policy:** hold, then 429 — confirmed.

Remaining:

1. **Server software** behind each base URI (llama.cpp `server` or custom) —
   does each expose `/health` or `/v1/models` for health probing?
2. **Exact effort wire encoding** on the servers (probed during M2; the
   `compat.thinking` map is config-driven until then).

## 14. Implementation plan

Repo layout:

```
Harp/
├── DESIGN.md                  ← this document
├── cmd/Harp/main.go
├── internal/
│   ├── config/                # YAML schema, validation, hot-reload
│   ├── api/                   # HTTP handlers, model resolution
│   ├── scheduler/             # slots, queue, affinity, routing policy
│   ├── backend/               # client, health probes, circuit breaker
│   ├── translate/             # per-backend request/response compat
│   ├── sse/                   # streaming relay helpers
│   └── metrics/               # /status, Prometheus, structured logs
├── test/fakebackend/          # stub servers: slow streams, slot caps,
│                              #   mid-stream death, 429s — for CI tests
└── configs/Harp.example.yaml
```

| Milestone | Scope | Exit criterion |
|---|---|---|
| **M0 — usable skeleton** ✅ | Config, `/v1/models`, non-streaming passthrough, slot semaphores, least-inflight routing | `curl` through proxy to one real backend works; two concurrent requests never exceed a 1-slot backend |
| **M1 — agent-ready** ✅ (proxy side; DSH end-to-end lands with the wiring step) | Streaming relay + keep-alives, cancellation propagation, queue (hold/reject), affinity routing | DSH subagents run in parallel end-to-end; canceling an agent frees its slot; affinity hits visible in `/status` |
| **M2 — resilient** ✅ | Compat translation, health probes, circuit breaker, failover retries | Killing a backend mid-run degrades gracefully; recovery is automatic; effort-level mapping (`none` disables thinking, levels raise it) verified against the real servers |
| **M3 — observable & tested** ✅ | Metrics, `/status`, logs, fake-backend test suite (scheduling invariants under load/failures) | `go test ./...` covers slot invariant, queue timeout, affinity, breaker, cancel (breaker + failover + compat landed early, with M2) — 50 tests, adding slot invariant under 24-way load, cancel-under-load, kill→auto-recovery e2e, and `/status`+`/metrics` under load |
| **M4 — integrated** | Real fleet config, DSH provider wiring, tuning pass on weights & Halo capacity | Your actual machines run a multi-subagent session through the proxy |

Estimate: M0–M1 are the bulk of the work; M2–M4 are hardening and wiring.

## 15. Acceptance checklist (v1)

- [x] No backend ever receives more concurrent requests than `max_concurrency`.
      (slot-invariant tests; live 7-streams-vs-5-slots stress, `inflight` back to 0)
- [x] Canceled client request cancels upstream generation within ~1 s.
      (cancel tests + live: cancels are `ClassClient` — no error/degradation side effects)
- [x] Streaming works through the proxy with SSE keep-alives during queue waits.
      (live: queued responses start with `: Harp queued` comments; DSH end-to-end pending wiring)
- [ ] Affinity keeps a multi-turn conversation on one node (cache-hit t/s
      visible on turn 2+); a saturated affinity target overflows safely.
      (routing verified by tests incl. overflow + snap-back; node-1 back
      up — cache-hit visibility re-check now actionable, still pending)
- [x] Backend killed → excluded within one health interval; recovered →
      back in rotation without restart.
      (unit: full open→half-open→close cycle incl. 5xx counting and
      in-flight-success recovery; e2e: probe-only parking, 503
      circuit_open, pinned 502, failover on dial/5xx, no failover on 4xx;
      M3 e2e: kill → failover → park → revive → back in rotation, no
      restart. Live, at human timescale: node-1 dark ~1 h (network
      shuffle) — parked, pool served via node-3 (the max_attempts=3 fix
      proven in production); a server update brought it back on WiFi and
      the half-open probe closed the circuit automatically, traffic
      rebalanced by weight. node-2 still down.)
- [x] All-slots-busy + all-queued → 429 with `Retry-After`, never a hang.
      (queue_timeout / queue_full / reject-mode tests)
- [ ] Effort levels `off/low/high/xhigh` selectable per subagent; `none`
      verifiably disables thinking on the backend.
      (`none`-disables verified on Halo and — after its power-on — on
      node-1: 0 reasoning tokens, `high` gradated, both through the
      proxy; fleet-wide passthrough. Per-subagent selection still needs
      the fresh-session DSH e2e.)
- [x] `/status` and `/metrics` reflect reality under load.
      (load tests: mid-flight inflight gauges, post-load zero, exact
      request-counter match, §10 families present; live scrapes on the
      mixed fleet.)
