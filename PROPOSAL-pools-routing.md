# Proposal — Self-Contained Pools (routing-model redesign)

**Status:** IMPLEMENTED (2026-12-19). The pool-only routing model described here
is what `internal/scheduler` implements. Pools are the only routing primitive;
each pool is a caller-facing `name` plus its own inline `nodes`.

---

## 1. What changes, and why

Today Harp has **two** routing mechanisms:

1. **Implicit pools** — every alias-free backend joins the pool of each model
   it serves; a `pools:` entry only lends a caller-facing name to that derived
   pool (the model id always resolves too).
2. **Specials** — a backend carrying a live `alias` is *reserved*: pinned to
   that one node, out of every pool, serving `alias_model` with `alias_effort`.

This proposal collapses both into **one**: *every route is a pool.* A pool is a
fully self-contained definition — a caller-facing `name` plus its own inline
`nodes`, each node fully specified (name, model, effort, uri, capacity,
compat). A former "special" stops being special: it is simply a **one-node
pool**. Nodes may be duplicated across pools; each copy is an independent
backend with its own slot budget.

**Motivations**

- **One primitive instead of two.** No more "pool vs. special" mental split;
  `Resolve` becomes a single lookup: *pool name → candidate nodes*.
- **No hidden state.** The current model derives pool membership implicitly
  and silently evicts a node from its pool the moment an `alias` is added.
  The new model is WYSIWYG: what the config says is exactly what runs.
- **GUI-editable.** Each pool is a standalone, fixed-field unit — the ideal
  shape for an editor-style config GUI (elevated to a design goal, §8).
- **Multi-model capable.** A pool may group nodes serving *different* models
  (e.g. a `draft` pool of small, fast models), which the current single-model
  fleet assumption forbids (§2).
- **Mechanism, not policy.** The proxy supplies scheduling; resource policy
  (e.g. two pools competing for one box) belongs to the operator (§7).

---

## 2. Non-goal change (deliberate)

Current DESIGN.md §2 states:

> Not a multi-model router between *different* models (all fleet nodes serve
> the same model; the proxy routes by capacity, not by model quality).

**This proposal intentionally retires that constraint.** Pools may contain
nodes serving *different* models, and callers route by pool name. The proxy
still does **not** rank or select between models by quality — it routes to a
pool, and a pool may span models — but "single-model fleet only" is no longer
a boundary. §2 must be revised to match.

---

## 3. Core concepts (revised §4)

| Concept | Definition |
|---|---|
| **Node** | One fully-specified server *within a pool*: `name`, `model`, `base_urls`, `max_concurrency`, `weight`, `single_user_tps`, optional `effort`, `compat`, `api_key`. The unit of capacity and health. |
| **Pool** | A caller-facing `name` plus a list of `nodes` (one or more). Requests naming the pool are scheduled across its nodes' free slots. A pool's nodes **may serve different models**. |
| **Slot** | Unchanged: the admission unit, held per node instance from dispatch until response completion. `inflight < max_concurrency` remains a hard invariant **per node instance**. |
| **Affinity key** | Unchanged: a stable conversation hash used to prefer the node likely holding its prompt cache (scoped within a pool). |

**Removed concepts:** *backend alias*, *pinned request*, *implicit pool
membership*, and the `alias_model` / `alias_effort` / `enabled` /
`alias_enabled` reservation fields. A former "special" is now just a pool with
one node; "reservation" is simply "this node is listed in only this pool."

---

## 4. Model name resolution (replaces §5.1)

A request's `model` field resolves as:

1. **Pool name** — exact match against a declared pool's `name`. Scheduled
   across that pool's healthy nodes with a free slot.
2. **Unknown** → `404` with an OpenAI-shaped error listing available pool
   names.

Canonical model ids **do not resolve** — they are node attributes, not routing
keys. *(Resolved Q1: pool-names-only; no direct model-id resolution.)*

Responses **echo the requested pool name** (rewritten from the serving node's
model), so DSH session logs and model defaults stay consistent regardless of
which node actually served the request — identical to today's alias behavior.

`/v1/models` lists pool names:

```json
{ "object": "list", "data": [
  { "id": "deepseek", "object": "model", "owned_by": "Harp" },
  { "id": "qwen",     "object": "model", "owned_by": "Harp" },
  { "id": "draft",    "object": "model", "owned_by": "Harp" }
]}
```

Context windows / max output are intentionally **not** exposed here (resolved
Q4): DSH declares them in its own provider config, so bare pool names suffice.

---

## 5. Routing decision order (replaces §6.2)

For a request to pool **P**, in order:

1. **Health filter** — drop nodes whose circuit is open.
2. **Affinity preference** — if the conversation's affinity key maps to a
   still-healthy node *in P* with a free slot, use it (the cache-hit path).
3. **Least-inflight, speed-weighted** — among nodes with a free slot, pick the
   one minimizing `inflight / weight`; tie-break: fewer inflight, then config
   order.
4. **Queue or reject** — §6.4 unchanged (FIFO hold, `max_wait`,
   `429 + Retry-After`, keep-alives).

A **single-node pool** is just a pool whose candidate set has one member:
steps 2–3 are trivial and there is no failover target — behaviorally identical
to today's pinned requests. The internal `Kind` (pinned vs. pooled) collapses
into "a pool with N nodes."

---

## 6. Configuration (replaces §9)

Single YAML file, validated at startup, hot-reloaded as today. The top-level
shape (`listen`, `api_key`, `defaults`, `affinity`) is unchanged; **`backends:`
and `pools:` are replaced by a single `pools:` block** whose nodes are inline.

### 6.1 Worked example (current fleet)

```yaml
listen: "0.0.0.0:8787"
api_key: ""

defaults:
  connect_timeout: 5s
  queue:
    mode: hold                 # FIFO hold up to max_wait, then 429 + Retry-After
    max_wait: 60s
    max_depth: 64
  health:
    interval: 15s
    timeout: 3s
    probe_threshold: 2
    request_threshold: 3
    cooldown: 30s
  retry:
    max_attempts: 3

affinity:
  enabled: true
  ttl: 2h
  max_entries: 4096
  overflow_when_degraded:
    enabled: true
    inflight_ratio: 0.5
    tps_ratio: 0.5

pools:
  # A former "special" is now just a one-node pool.
  - name: deepseek
    nodes:
      - name: node-1
        model: deepseek-v4.1-flash-1214   # canonical id sent on the wire
        base_urls:                        # list preserved for NIC failover
          - "http://192.0.2.20:8080/v1"    # WiFi (currently connected)
          - "http://192.0.2.162:8080/v1"   # Ethernet
        max_concurrency: 1
        weight: 175
        single_user_tps: 200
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
        single_user_tps: 200
        compat:
          maxTokensField: max_tokens
          supportsDeveloperRole: false
      - name: node-3
        model: qwen4-35b-a3b
        base_urls: ["http://192.0.2.36:8080/v1"]
        max_concurrency: 5
        weight: 100
        single_user_tps: 110
        compat:
          maxTokensField: max_tokens
          supportsDeveloperRole: false

  # Heterogeneous pool: nodes may serve different models.
  - name: draft
    nodes:
      - name: draft-a
        model: <small-fast-model>
        base_urls: ["http://192.0.2.x:8080/v1"]
        max_concurrency: 4
        weight: 300
        single_user_tps: 400
        compat:
          maxTokensField: max_tokens
          supportsDeveloperRole: false
      # A second, *different* small model is legal here too:
      # - name: draft-b
      #   model: <another-small-model>
      #   ...
```

### 6.2 Field reference

**Pool**

| Field | Req | Meaning |
|---|---|---|
| `name` | yes | Caller-facing routing name (what `model:` carries). Unique across pools. |
| `nodes` | yes | One or more inline node definitions. |

**Node**

| Field | Req | Meaning |
|---|---|---|
| `name` | yes | Human-readable id; unique **within the pool**. Used by `/status` + logs as `pool/node`. |
| `model` | yes | Canonical model id sent on the wire to this node. |
| `base_urls` | yes | Address list for this node (list kept for NIC failover; a single string is still accepted). |
| `max_concurrency` | yes | Slot budget for this node **instance**. |
| `weight` | rec | Decode t/s; scheduling weight. |
| `single_user_tps` | rec | Baseline decode t/s for the degradation gate. |
| `effort` | no | If set, stamps `reasoning_effort` on every request routed to this node (§7). |
| `compat` | no | Per-node request-translation overrides (§7.2/§7.5). |
| `api_key` | no | This node's own key (none on the LAN today). |
| `enabled` | no | Default `true`. `false` parks the node for planned maintenance without deleting its config (unexpected failures are the circuit breaker's job). |

---

## 7. Effort, capacity, and policy

- **Effort lives on the node.** An optional per-node `effort`
  (`none|low|medium|high|xhigh`); when set, every request routed to that node
  gets that `reasoning_effort` stamped, overriding the caller. This replaces
  **both** the current node-level `effort` and `alias_effort` — with no
  aliases there is nothing to override, so one field suffices.
- **Capacity is per node instance.** A node duplicated across two pools is two
  independent backends, each with its own `max_concurrency`. If both pools
  saturate their copy, the physical box can be oversubscribed — **that is the
  operator's call** (size each copy's `max_concurrency` so the total stays
  within what the box truly handles). The proxy supplies the mechanism; it does
  not police resource policy.
- **No dedupe magic.** Identical `name` + `base_urls` across pools are *not*
  merged. What you write is what runs.

---

## 8. Design goal: GUI-editable

Self-contained pools are chosen partly because they are the easiest config
shape to build an editor against:

- **Each pool is a standalone unit** — render as a card/panel; editing one
  never requires understanding another or maintaining cross-references (no
  dangling-node checks, no "used by N pools" bookkeeping).
- **Nodes are local and fixed-field** — the node schema maps directly onto form
  inputs; a GUI can generate its editor from the schema.
- **Duplication is a visible, first-class action** — "copy this node into
  another pool" is honest WYSIWYG, not a shared reference the UI must explain.
- **Independent validation** — each pool validates in isolation.

The current model would be miserable to make WYSIWYG (a GUI would have to
*explain* that adding an alias silently evicts a node from its pool). This
redesign removes that problem at the root.

---

## 9. Migration notes

- **Config is a breaking change.** The existing `Harp.yaml` will not load
  as-is. Migration mapping:
  - each alias backend (`alias:` live) → a **one-node pool** named after the
    alias, node `model` = `alias_model`, node `effort` = `alias_effort`;
  - each model's implicit pool → a **named pool** whose `nodes` are its
    alias-free backends serving that model;
  - backend `models` / `alias_model` move onto the node's `model`.
- **node-1's dual role becomes explicit.** Today it serves deepseek via alias
  but *could* rejoin qwen by flipping `alias_enabled: false`. In the new model
  it is either in the `deepseek` pool only, **or** duplicated into both pools
  (two node definitions → two slot budgets → oversubscription risk, §7).
- **DSH provider.** Currently uses `qwen-pool` + `deepseek`. These become pool
  names — keep pool names matching (or update the DSH profile) so the provider
  keeps resolving.
- **`/status`, `/metrics`, logs.** Backends are identified as `pool/node` to
  disambiguate duplicated nodes.

---

## 10. Decisions

**Resolved (2026-12-18):**

- **Q1 — Resolution:** pool-names-only. The pool `name` is the only routable
  string; canonical model ids are node attributes and never resolve (§4).
- **Q2 — Node `name`:** required. Enables the GUI fleet view — name + IP +
  up/down (§8).
- **Q3 — `enabled` flag:** kept — optional per-node, default `true`, for
  planned maintenance (§6.2).
- **Q4 — Model metadata:** deferred. `/v1/models` stays bare pool names;
  context windows remain declared in the DSH provider config.

**One remaining:**

- **Q5 — qwen pool name:** `qwen-pool` (DSH works unchanged) vs `qwen`
  (cleaner; requires a DSH provider edit). Lean: `qwen`.