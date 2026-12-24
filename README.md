# Harp

**Home AI Routing Pool** — a single-binary proxy that pools OpenAI-compatible
inference endpoints across a LAN fleet. Point several llama.cpp / vLLM /
Ollama boxes at one address and Harp turns them into a resilient pool: route by
model name, balance load, fail over dead nodes, and keep conversations sticky —
all behind the OpenAI API your clients already speak.

![HARP dashboard](docs/images/dashboard.png)

*The admin dashboard: live pool/node health, decode throughput, and hot-reload
editing (localhost-only).*

## Why

Running local inference usually means several machines, each exposing its own
endpoint. Clients then have to know *which* box to hit, and nothing happens when
one dies. Harp sits in front and makes the fleet behave as one service:

- a request names a **pool** (not a machine), and Harp picks a healthy node;
- saturated or dead nodes are **parked automatically** and traffic flows around
  them;
- a multi-step **conversation stays on one node** when you want that.

## Features

- **Pool by name** — set `model: <pool>` and Harp routes to a healthy node.
- **Weighted balancing** with per-node concurrency caps.
- **Health probes + circuit breaker** — failing nodes park themselves and rejoin
  when healthy; failed requests retry across the pool.
- **Conversation affinity** — sticky routing with a configurable TTL, plus
  optional congestion-aware overflow to a faster free node.
- **Multi-address nodes** — list several URLs per node (e.g. Ethernet + WiFi);
  Harp follows the last one that answered.
- **Pool display names** — give a pool a human-readable label; it flows to
  clients via `/v1/models` (`display_name`) while the routing alias stays the
  pool name.
- **Live dashboard** — a localhost-only web UI to edit pools/nodes, watch health
  and throughput, and hot-reload without dropping in-flight requests.
- **OpenAI-compatible** — `/v1/chat/completions` (streaming included) and
  `/v1/models`; works with any OpenAI SDK or client.
- **One binary, one YAML file** — pure Go, no external services.

## Quick start

**Requirements:** Go 1.27+ and at least one OpenAI-compatible inference server
on your network (llama.cpp, vLLM, Ollama, LM Studio, …).

### 1. Build

```sh
go build -o harp ./cmd/harp
# or: go install ./cmd/harp   (puts `harp` in your GOPATH/bin)
```

### 2. Configure

Scaffold a starter config, or copy the annotated example:

```sh
./harp init
#  — or —
cp configs/harp.example.yaml configs/harp.yaml
```

Point the node(s) at your server(s):

```yaml
pools:
  - name: mypool
    nodes:
      - name: gpu-1
        model: my-model                            # model id your server exposes
        base_urls: ["http://192.0.2.10:8080/v1"]
        max_concurrency: 2                         # simultaneous requests
        weight: 100
```

### 3. Run

```sh
./harp
```

Harp binds the **proxy** on `:8787` and the **admin dashboard** on
`127.0.0.1:8788`.

### 4. Send a request

The `model` field is the **pool name**:

```sh
curl http://localhost:8787/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model": "mypool", "messages": [{"role": "user", "content": "Hello!"}]}'
```

Streaming works the same as any OpenAI client (`"stream": true`).

One Harp instance can serve **multiple pools**, and each pool's **nodes** can
run different models and engines. Agents and clients pick a pool by setting
`model` to that pool's name; Harp forwards each request to a healthy node in
that pool, rewriting the `model` field to whatever that node is configured
with:

![Multiple pools with different models](docs/images/multi-pool.png)

*Two pools side by side: `Qwen4-35B-A3B (qwen)` spread across three nodes —
which actually run three different model variants (`qwen4-35b-a3b-ud-q4_k_xl`,
`qwen4`, `qwen4-35b-a3b`) — and `Qwen3.8-flash-next (guga)` on a single node.
Clients choose between pools by name; the admin bar at the top shows the
draft workflow: edits accumulate as "unsaved changes" until you Save & reload
(or Discard).*

### 5. Manage the fleet

Open **http://127.0.0.1:8788** to add/edit pools and nodes, watch live health
and decode throughput, and hot-reload changes without dropping requests. The
admin plane binds to **localhost only** — editing power never crosses the
network. You can also build your whole fleet from the dashboard: run Harp with
the starter config, then add nodes through the UI. Double-click a pool header
to give it a display name for clients.

![HARP dashboard under load](docs/images/dashboard-active.jpg)

*Every node in the pool serving: live jobs, in-flight capacity bars, and
per-node decode throughput — refreshed every 3 seconds.*

## Configuration

Everything lives in one YAML file — `harp.yaml` or `configs/harp.yaml`
(auto-discovered). Only `pools` is required; `listen`, `defaults`, and
`affinity` all have sensible defaults. A fully commented reference is in
[`configs/harp.example.yaml`](configs/harp.example.yaml); the architecture and
design rationale are in [DESIGN.md](DESIGN.md).

| Flag | Default | Purpose |
|---|---|---|
| `-config` | auto-discover | path to the config file |
| `-admin-addr` | `127.0.0.1:8788` | admin/dashboard listen address |
| `-admin-token` | *(none)* | optional token for the admin plane |

## Security notes

- The proxy port (`:8787`) is meant for a **trusted LAN**; with no `api_key` it
  is unauthenticated. Set a top-level `api_key` (and/or per-node keys) if you
  need auth. The dashboard/admin plane is **localhost-only** by default.
- Node API keys are **write-only**: the status feed exposes a `has_api_key`
  boolean, never the value. Keys you set in the dashboard are stored in
  plaintext in your config file — fine for a homelab, but **don't commit your
  real `harp.yaml`** (it's gitignored; the repo ships `harp.example.yaml`).

## License

MIT — see [LICENSE](LICENSE).