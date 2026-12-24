// Package config loads and validates Harp's YAML configuration.
package config

import (
	"fmt"
	"math"
	"net/url"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the full harp.yaml document.
type Config struct {
	Listen   string         `yaml:"listen"`
	APIKey   string         `yaml:"api_key"`
	Defaults Defaults       `yaml:"defaults"`
	Affinity AffinityConfig `yaml:"affinity"`
	Pools    []Pool         `yaml:"pools"`

	dialTimeout     time.Duration // parsed from Defaults.ConnectTimeout
	queueMaxWait    time.Duration // parsed from Defaults.Queue.MaxWait
	affinityEnabled bool          // parsed from Affinity.Enabled (default true)
	affinityTTL     time.Duration // parsed from Affinity.TTL

	overflowDegraded      bool          // parsed from Affinity.OverflowWhenDegraded.Enabled (opt-in)
	overflowInflightRatio float64       // parsed; default 0.5
	healthInterval        time.Duration // parsed from Defaults.Health.Interval
	healthTimeout         time.Duration // parsed from Defaults.Health.Timeout
	healthCooldown        time.Duration // parsed from Defaults.Health.Cooldown
	probeThreshold        int           // parsed from Defaults.Health.ProbeThreshold
	requestThreshold      int           // parsed from Defaults.Health.RequestThreshold
	retryMaxAttempts      int           // parsed from Defaults.Retry.MaxAttempts
}

// AffinityConfig controls conversation→backend stickiness (DESIGN §6.3).
type AffinityConfig struct {
	Enabled    *bool  `yaml:"enabled"` // nil → true
	TTL        string `yaml:"ttl"`     // idle expiry, default 2h
	MaxEntries int    `yaml:"max_entries"`

	// OverflowWhenDegraded lets a conversation leave a home backend that is
	// free but crawling (congested, or decoding far below its single-user
	// baseline) for a faster free node — the "grab the fast connection"
	// policy (2026-12-12). Opt-in.
	OverflowWhenDegraded OverflowWhenDegraded `yaml:"overflow_when_degraded"`
}

// OverflowWhenDegraded tunes congestion-aware affinity overflow.
type OverflowWhenDegraded struct {
	Enabled       *bool   `yaml:"enabled"`        // nil → false
	InflightRatio float64 `yaml:"inflight_ratio"` // inflight/capacity ≥ this → degraded; default 0.5
}

// Defaults holds fleet-wide settings.
type Defaults struct {
	ConnectTimeout string `yaml:"connect_timeout"`
	Queue          struct {
		Mode     string `yaml:"mode"` // hold | reject (reject lands with M1's queue)
		MaxWait  string `yaml:"max_wait"`
		MaxDepth int    `yaml:"max_depth"`
	} `yaml:"queue"`
	Health HealthDefaults `yaml:"health"`
	Retry  RetryDefaults  `yaml:"retry"`
}

// HealthDefaults controls the active probe loop and the circuit breaker
// (DESIGN §8.1). Probe and request failures share one breaker; either
// threshold opening the circuit parks the backend for the cooldown.
type HealthDefaults struct {
	Interval         string `yaml:"interval"`          // probe cadence, default 15s
	Timeout          string `yaml:"timeout"`           // per-probe timeout, default 3s
	ProbeThreshold   int    `yaml:"probe_threshold"`   // consecutive probe failures → open, default 2
	RequestThreshold int    `yaml:"request_threshold"` // consecutive request failures → open, default 3
	Cooldown         string `yaml:"cooldown"`          // open → half-open, default 30s
}

// RetryDefaults controls pooled-request failover (DESIGN §8.2).
type RetryDefaults struct {
	MaxAttempts int `yaml:"max_attempts"` // total attempts per pooled request, default 2
}

// BackendCompat declares per-backend request-shape corrections
// (DESIGN §7.2). The proxy applies the same corrections DSH's own compat
// switches would — but centrally, so DSH config stays minimal.
type BackendCompat struct {
	// MaxTokensField is the output-cap field the backend reads:
	// "max_tokens" or "max_completion_tokens". Empty passes through.
	MaxTokensField string `yaml:"maxTokensField"`
	// SupportsDeveloperRole false rewrites developer→system roles.
	// Nil or true leaves roles untouched.
	SupportsDeveloperRole *bool `yaml:"supportsDeveloperRole"`
	// Thinking maps a wire effort value (e.g. "none") to a request patch
	// deep-merged into the body (DESIGN §7.5). Absent/empty = passthrough.
	Thinking map[string]any `yaml:"thinking"`
}

// Node is one fully-specified inference node within a pool (DESIGN §4/§9).
// At runtime each node definition becomes a Backend instance; a node listed
// in two pools is written twice and runs as two independent backends.
type Node struct {
	Name           string        `yaml:"name"` // unique within the pool; /status and logs identify it as pool/node
	Model          string        `yaml:"model"`
	BaseURL        string        `yaml:"base_url"` // single-address shorthand; base_urls wins when both are set
	BaseURLs       []string      `yaml:"base_urls"`
	APIKey         string        `yaml:"api_key"`
	MaxConcurrency int           `yaml:"max_concurrency"`
	Weight         float64       `yaml:"weight"`
	Effort         string        `yaml:"effort"`  // fixed reasoning_effort stamped on every request to this node; empty = passthrough
	Enabled        *bool         `yaml:"enabled"` // nil or true → active; false → configured but excluded from the fleet
	Compat         BackendCompat `yaml:"compat"`
	HealthPath     string        `yaml:"health_path"` // explicit probe path (server-root relative); "" → derived

	endpoints []string // normalized base URLs in dial order, set by Load
}

// validEfforts is the reasoning_effort vocabulary this fleet's servers
// understand. Extending it is a one-line change when a future model needs
// another spelling. Keys are lowercase; NormalizeEffort canonicalizes input.
var validEfforts = map[string]bool{
	"none": true, "low": true, "medium": true, "high": true, "xhigh": true,
}

// ValidEffort reports whether s is a recognised reasoning_effort value.
// Case-insensitive: "Low", "HIGH", and "low" are all valid.
func ValidEffort(s string) bool { return validEfforts[strings.ToLower(strings.TrimSpace(s))] }

// NormalizeEffort returns the canonical lowercase form of an effort value,
// or "" if s is empty. Callers should store the normalized form so config
// files and API responses stay consistent regardless of how it was typed.
func NormalizeEffort(s string) string { return strings.ToLower(strings.TrimSpace(s)) }

// Pool is a caller-facing routing name plus its own inline node list
// (DESIGN §4/§9). Pools are the only routing primitive: a request's model
// field must name a pool; canonical model ids never resolve.
type Pool struct {
	Name        string `yaml:"name"`
	DisplayName string `yaml:"display_name,omitempty"` // human-readable label for UIs; empty = use Name
	Effort      string `yaml:"effort"`                 // default reasoning_effort for all nodes; empty = passthrough
	Nodes       []Node `yaml:"nodes"`
}

// Endpoints returns the backend's normalized base URLs in dial order.
func (n *Node) Endpoints() []string { return append([]string(nil), n.endpoints...) }

// validate checks the compat block's shape (DESIGN §7.2).
func (c BackendCompat) validate(id string) error {
	switch c.MaxTokensField {
	case "", "max_tokens", "max_completion_tokens":
	default:
		return fmt.Errorf("node %q: compat.maxTokensField must be max_tokens or max_completion_tokens, got %q", id, c.MaxTokensField)
	}
	for level, patch := range c.Thinking {
		if _, ok := patch.(map[string]any); !ok {
			return fmt.Errorf("node %q: compat.thinking.%s must be a request-patch object", id, level)
		}
	}
	return nil
}

// DialTimeout returns the parsed defaults.connect_timeout.
func (c *Config) DialTimeout() time.Duration { return c.dialTimeout }

// QueueMaxWait returns the parsed defaults.queue.max_wait.
func (c *Config) QueueMaxWait() time.Duration { return c.queueMaxWait }

// AffinityEnabled reports whether conversation stickiness is on (default true).
func (c *Config) AffinityEnabled() bool { return c.affinityEnabled }

// AffinityTTL returns the parsed affinity.ttl.
func (c *Config) AffinityTTL() time.Duration { return c.affinityTTL }

// OverflowDegradedEnabled reports whether speed-aware affinity overflow is on.
func (c *Config) OverflowDegradedEnabled() bool { return c.overflowDegraded }

// OverflowInflightRatio returns the congestion threshold (default 0.5).
func (c *Config) OverflowInflightRatio() float64 { return c.overflowInflightRatio }

// HealthInterval returns the active probe cadence.
func (c *Config) HealthInterval() time.Duration { return c.healthInterval }

// HealthTimeout returns the per-probe timeout.
func (c *Config) HealthTimeout() time.Duration { return c.healthTimeout }

// HealthCooldown returns how long an open circuit stays parked.
func (c *Config) HealthCooldown() time.Duration { return c.healthCooldown }

// ProbeThreshold returns the consecutive-probe-failure count that opens
// the circuit.
func (c *Config) ProbeThreshold() int { return c.probeThreshold }

// RequestThreshold returns the consecutive-request-failure count that
// opens the circuit.
func (c *Config) RequestThreshold() int { return c.requestThreshold }

// RetryMaxAttempts returns the total attempts per pooled request.
func (c *Config) RetryMaxAttempts() int { return c.retryMaxAttempts }

// Load reads, parses, and validates a config file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	if err := cfg.normalize(); err != nil {
		return nil, fmt.Errorf("invalid config %s: %w", path, err)
	}
	return &cfg, nil
}

// Save writes the config back to path as canonical YAML. It enforces the
// commit rule: at least one pool must have at least one enabled node — a
// fleet with nothing to serve is never persisted, even though intermediate
// editing states (empty pool, all nodes parked) are allowed while working.
// The written form is round-tripped through parse+normalize so the file on
// disk is only replaced once it is known valid. Comments are not preserved —
// the previous file is kept as a timestamped .bak sibling before the overwrite.
func (c *Config) Save(path string) error {
	if err := c.checkSavable(); err != nil {
		return err
	}
	data, err := yaml.Marshal(c.forSave())
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	// Round-trip validation: parse + normalize exactly as Load would.
	var check Config
	if err := yaml.Unmarshal(data, &check); err != nil {
		return fmt.Errorf("save aborted, config not writable: %w", err)
	}
	if err := check.normalize(); err != nil {
		return fmt.Errorf("save aborted, invalid config: %w", err)
	}
	// Keep the previous file before overwriting.
	if old, err := os.ReadFile(path); err == nil {
		bak := fmt.Sprintf("%s.bak-%s", path, time.Now().Format("20060102-150405"))
		if err := os.WriteFile(bak, old, 0o644); err != nil {
			return fmt.Errorf("write backup %s: %w", bak, err)
		}
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("replace %s: %w", path, err)
	}
	return nil
}

// CheckSavable enforces the commit rule: the config must be able to serve
// traffic — at least one pool with at least one enabled node. Intermediate
// editing states (an empty pool being built up, every node briefly parked)
// are fine; this only gates what gets persisted and reloaded.
func (c *Config) CheckSavable() error {
	return c.checkSavable()
}

// checkSavable is the internal implementation.
func (c *Config) checkSavable() error {
	servable := 0
	for _, p := range c.Pools {
		for _, n := range p.Nodes {
			if n.IsEnabled() {
				servable++
				break // one enabled node in this pool is enough
			}
		}
	}
	if servable == 0 {
		return fmt.Errorf("cannot save: the fleet has no servable pool — add at least one node and enable it before saving")
	}
	return nil
}

// forSave returns a copy of the config shaped for YAML emission: only
// meaningful fields are set, so the output stays clean (no zero-valued
// noise). Pointers that encode "unset vs false" are emitted explicitly.
func (c *Config) forSave() Config {
	out := Config{
		Listen:   c.Listen,
		APIKey:   c.APIKey,
		Defaults: c.Defaults,
		Affinity: AffinityConfig{
			Enabled:    boolPtr(c.AffinityEnabled()),
			TTL:        c.Affinity.TTL,
			MaxEntries: c.Affinity.MaxEntries,
			OverflowWhenDegraded: OverflowWhenDegraded{
				Enabled:       boolPtr(c.OverflowDegradedEnabled()),
				InflightRatio: c.overflowInflightRatio,
			},
		},
	}
	if out.Defaults.Queue.Mode == "" {
		out.Defaults.Queue.Mode = "hold"
	}
	if out.Defaults.Queue.MaxWait == "" {
		out.Defaults.Queue.MaxWait = "60s"
	}
	if out.Defaults.Queue.MaxDepth == 0 {
		out.Defaults.Queue.MaxDepth = 64
	}
	if out.Defaults.Health.Interval == "" {
		out.Defaults.Health.Interval = "15s"
	}
	if out.Defaults.Health.Timeout == "" {
		out.Defaults.Health.Timeout = "3s"
	}
	if out.Defaults.Health.ProbeThreshold == 0 {
		out.Defaults.Health.ProbeThreshold = 2
	}
	if out.Defaults.Health.RequestThreshold == 0 {
		out.Defaults.Health.RequestThreshold = 3
	}
	if out.Defaults.Health.Cooldown == "" {
		out.Defaults.Health.Cooldown = "30s"
	}
	if out.Defaults.Retry.MaxAttempts == 0 {
		out.Defaults.Retry.MaxAttempts = 2
	}
	out.Pools = make([]Pool, 0, len(c.Pools))
	for _, p := range c.Pools {
		// Copy every persisted pool field: DisplayName and Effort were
		// dropped here, so saving never wrote them to disk and a restart
		// silently lost them.
		np := Pool{Name: p.Name, DisplayName: p.DisplayName, Effort: p.Effort, Nodes: make([]Node, 0, len(p.Nodes))}
		for _, n := range p.Nodes {
			nn := Node{
				Name:           n.Name,
				Model:          n.Model,
				BaseURLs:       append([]string(nil), n.endpoints...),
				APIKey:         n.APIKey,
				MaxConcurrency: n.MaxConcurrency,
				Weight:         n.Weight,
				Effort:         n.Effort,
				Enabled:        boolPtr(n.IsEnabled()),
				Compat:         n.Compat,
				HealthPath:     n.HealthPath,
			}
			np.Nodes = append(np.Nodes, nn)
		}
		out.Pools = append(out.Pools, np)
	}
	return out
}

func boolPtr(b bool) *bool { return &b }

// --- structured mutations (admin plane) ------------------------------------
//
// The admin UI never shows raw YAML: operators add pools, add/edit/toggle/
// delete nodes, and move nodes between pools through discrete operations.
// Each helper mutates the Config in place; the caller validates by running
// normalize() and then persists via Save + scheduler Reload. Operations that
// would produce an invalid fleet (empty pool, duplicate names) are rejected
// here so the UI can surface a clear message before anything is written.

// FindPool returns the index of the named pool, or -1.
func (c *Config) FindPool(name string) int {
	for i := range c.Pools {
		if c.Pools[i].Name == name {
			return i
		}
	}
	return -1
}

// FindNode returns the index of the named node within the named pool, or -1.
func (c *Config) FindNode(pool, node string) int {
	pi := c.FindPool(pool)
	if pi < 0 {
		return -1
	}
	for i := range c.Pools[pi].Nodes {
		if c.Pools[pi].Nodes[i].Name == node {
			return i
		}
	}
	return -1
}

// CloneNode deep-copies a node (including its compat block and endpoints).
func (n Node) Clone() Node {
	c := n
	c.BaseURLs = append([]string(nil), n.BaseURLs...)
	c.Compat.Thinking = make(map[string]any, len(n.Compat.Thinking))
	for k, v := range n.Compat.Thinking {
		c.Compat.Thinking[k] = v
	}
	if n.Enabled != nil {
		e := *n.Enabled
		c.Enabled = &e
	}
	return c
}

// AddPool appends a new empty pool. Fails on a duplicate name.
func (c *Config) AddPool(name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return fmt.Errorf("pool name is required")
	}
	if c.FindPool(name) >= 0 {
		return fmt.Errorf("pool %q already exists", name)
	}
	c.Pools = append(c.Pools, Pool{Name: name, Nodes: []Node{}})
	return nil
}

// RemovePool deletes a pool. Refused while it still has nodes — the operator
// must remove or move every node first (an empty pool would serve nothing).
func (c *Config) RemovePool(name string) error {
	pi := c.FindPool(name)
	if pi < 0 {
		return fmt.Errorf("pool %q not found", name)
	}
	if len(c.Pools[pi].Nodes) > 0 {
		return fmt.Errorf("pool %q still has %d node(s); remove or move them first",
			name, len(c.Pools[pi].Nodes))
	}
	c.Pools = append(c.Pools[:pi], c.Pools[pi+1:]...)
	return nil
}

// AddNode appends a node to a pool. Fails on duplicate node name in the pool.
func (c *Config) AddNode(pool string, n Node) error {
	pi := c.FindPool(pool)
	if pi < 0 {
		return fmt.Errorf("pool %q not found", pool)
	}
	n.Name = strings.TrimSpace(n.Name)
	if n.Name == "" {
		return fmt.Errorf("node name is required")
	}
	if c.FindNode(pool, n.Name) >= 0 {
		return fmt.Errorf("node %q already exists in pool %q", n.Name, pool)
	}
	c.Pools[pi].Nodes = append(c.Pools[pi].Nodes, n)
	return nil
}

// RemoveNode deletes a node from its pool.
func (c *Config) RemoveNode(pool, node string) error {
	pi := c.FindPool(pool)
	if pi < 0 {
		return fmt.Errorf("pool %q not found", pool)
	}
	ni := -1
	for i := range c.Pools[pi].Nodes {
		if c.Pools[pi].Nodes[i].Name == node {
			ni = i
			break
		}
	}
	if ni < 0 {
		return fmt.Errorf("node %q not found in pool %q", node, pool)
	}
	c.Pools[pi].Nodes = append(c.Pools[pi].Nodes[:ni], c.Pools[pi].Nodes[ni+1:]...)
	return nil
}

// SetNodeEnabled flips a node's enabled flag (planned-maintenance parking).
func (c *Config) SetNodeEnabled(pool, node string, enabled bool) error {
	pi := c.FindPool(pool)
	if pi < 0 {
		return fmt.Errorf("pool %q not found", pool)
	}
	for i := range c.Pools[pi].Nodes {
		if c.Pools[pi].Nodes[i].Name == node {
			c.Pools[pi].Nodes[i].Enabled = boolPtr(enabled)
			return nil
		}
	}
	return fmt.Errorf("node %q not found in pool %q", node, pool)
}

// ReorderNode moves a node to a new position within its pool (0-based index).
// This changes routing priority: the node at index 0 has highest priority.
func (c *Config) ReorderNode(pool, node string, newPos int) error {
	pi := c.FindPool(pool)
	if pi < 0 {
		return fmt.Errorf("pool %q not found", pool)
	}
	nodes := c.Pools[pi].Nodes
	curIdx := -1
	for i := range nodes {
		if nodes[i].Name == node {
			curIdx = i
			break
		}
	}
	if curIdx < 0 {
		return fmt.Errorf("node %q not found in pool %q", node, pool)
	}
	if newPos < 0 || newPos >= len(nodes) {
		return fmt.Errorf("new position %d out of range [0, %d)", newPos, len(nodes))
	}
	if curIdx == newPos {
		return nil // no-op
	}
	// Remove and re-insert at new position (build fresh slice to avoid aliasing).
	n := nodes[curIdx]
	rest := make([]Node, 0, len(nodes)-1)
	rest = append(rest, nodes[:curIdx]...)
	rest = append(rest, nodes[curIdx+1:]...)
	out := make([]Node, 0, len(nodes))
	out = append(out, rest[:newPos]...)
	out = append(out, n)
	out = append(out, rest[newPos:]...)
	c.Pools[pi].Nodes = out
	return nil
}

// MoveNode transfers a node from one pool to another, optionally renaming it.
// The node keeps its configuration; the new pool/node identity gets a fresh
// backend at runtime (state does not carry across pools by design).
func (c *Config) MoveNode(fromPool, node, toPool, newName string) error {
	if fromPool == toPool {
		return fmt.Errorf("source and destination pool are the same")
	}
	fi := c.FindPool(fromPool)
	ti := c.FindPool(toPool)
	if fi < 0 {
		return fmt.Errorf("source pool %q not found", fromPool)
	}
	if ti < 0 {
		return fmt.Errorf("destination pool %q not found", toPool)
	}
	nIdx := -1
	for i := range c.Pools[fi].Nodes {
		if c.Pools[fi].Nodes[i].Name == node {
			nIdx = i
			break
		}
	}
	if nIdx < 0 {
		return fmt.Errorf("node %q not found in pool %q", node, fromPool)
	}
	moved := c.Pools[fi].Nodes[nIdx].Clone()
	if newName != "" {
		moved.Name = strings.TrimSpace(newName)
	}
	if moved.Name == "" {
		return fmt.Errorf("node name is required")
	}
	if c.FindNode(toPool, moved.Name) >= 0 {
		return fmt.Errorf("node %q already exists in destination pool %q", moved.Name, toPool)
	}
	// Remove from source, append to destination.
	c.Pools[fi].Nodes = append(c.Pools[fi].Nodes[:nIdx], c.Pools[fi].Nodes[nIdx+1:]...)
	c.Pools[ti].Nodes = append(c.Pools[ti].Nodes, moved)
	return nil
}

// MergePool moves every node from one pool into another and deletes the
// (now empty) source pool. It is the "delete a non-empty pool" operation:
// instead of forcing the operator to relocate nodes one by one, they are
// transferred in bulk, preserving their order.
//
// The operation is atomic. The draft config is a shared pointer, so a bulk
// mutation that failed halfway would leave a half-merged draft; every
// node-name collision is therefore checked up front, before anything is
// mutated, and a refused merge leaves the config untouched.
//
// Moved nodes get fresh backend identities (pool/node changes), so health
// history and affinity do not carry across pools — same as MoveNode.
func (c *Config) MergePool(name, toPool string) error {
	if name == toPool {
		return fmt.Errorf("source and destination pool are the same")
	}
	fi := c.FindPool(name)
	ti := c.FindPool(toPool)
	if fi < 0 {
		return fmt.Errorf("pool %q not found", name)
	}
	if ti < 0 {
		return fmt.Errorf("destination pool %q not found", toPool)
	}
	// Pre-check every collision before mutating anything. Node names are
	// unique within a pool, so checking each source name against the
	// destination is sufficient — no moved node can collide with another.
	for _, n := range c.Pools[fi].Nodes {
		if c.FindNode(toPool, n.Name) >= 0 {
			return fmt.Errorf("node %q already exists in destination pool %q; rename or remove it first", n.Name, toPool)
		}
	}
	// Transfer every node (cloned, in order), then drop the emptied pool.
	moved := make([]Node, len(c.Pools[fi].Nodes))
	for i, n := range c.Pools[fi].Nodes {
		moved[i] = n.Clone()
	}
	c.Pools[fi].Nodes = nil
	c.Pools[ti].Nodes = append(c.Pools[ti].Nodes, moved...)
	c.Pools = append(c.Pools[:fi], c.Pools[fi+1:]...)
	return nil
}

// Validate re-runs the full normalization/validation on the mutated config.
// The admin plane calls this after every operation so an invalid intermediate
// state (e.g. a pool whose last node was just disabled) is caught before save.
func (c *Config) Validate() error {
	return c.normalize()
}

func (c *Config) normalize() error {
	if c.Listen == "" {
		c.Listen = ":8787"
	}
	if c.Defaults.ConnectTimeout == "" {
		c.Defaults.ConnectTimeout = "5s"
	}
	d, err := time.ParseDuration(c.Defaults.ConnectTimeout)
	if err != nil {
		return fmt.Errorf("defaults.connect_timeout: %w", err)
	}
	if d <= 0 {
		return fmt.Errorf("defaults.connect_timeout must be positive")
	}
	c.dialTimeout = d

	if c.Defaults.Queue.Mode == "" {
		c.Defaults.Queue.Mode = "hold"
	}
	if c.Defaults.Queue.Mode != "hold" && c.Defaults.Queue.Mode != "reject" {
		return fmt.Errorf("defaults.queue.mode must be \"hold\" or \"reject\", got %q", c.Defaults.Queue.Mode)
	}
	if c.Defaults.Queue.MaxWait == "" {
		c.Defaults.Queue.MaxWait = "60s"
	}
	mw, err := time.ParseDuration(c.Defaults.Queue.MaxWait)
	if err != nil {
		return fmt.Errorf("defaults.queue.max_wait: %w", err)
	}
	if mw <= 0 {
		return fmt.Errorf("defaults.queue.max_wait must be > 0, got %s", c.Defaults.Queue.MaxWait)
	}
	c.queueMaxWait = mw
	if c.Defaults.Queue.MaxDepth == 0 {
		c.Defaults.Queue.MaxDepth = 64
	}
	if c.Defaults.Queue.MaxDepth < 0 {
		return fmt.Errorf("defaults.queue.max_depth must not be negative")
	}

	// Health / circuit breaker (DESIGN §8.1).
	h := &c.Defaults.Health
	if h.Interval == "" {
		h.Interval = "15s"
	}
	hi, err := time.ParseDuration(h.Interval)
	if err != nil {
		return fmt.Errorf("defaults.health.interval: %w", err)
	}
	if hi <= 0 {
		return fmt.Errorf("defaults.health.interval must be positive")
	}
	c.healthInterval = hi
	if h.Timeout == "" {
		h.Timeout = "3s"
	}
	ht, err := time.ParseDuration(h.Timeout)
	if err != nil {
		return fmt.Errorf("defaults.health.timeout: %w", err)
	}
	if ht <= 0 {
		return fmt.Errorf("defaults.health.timeout must be positive")
	}
	c.healthTimeout = ht
	if h.ProbeThreshold == 0 {
		h.ProbeThreshold = 2
	}
	if h.ProbeThreshold < 1 {
		return fmt.Errorf("defaults.health.probe_threshold must be >= 1")
	}
	c.probeThreshold = h.ProbeThreshold
	if h.RequestThreshold == 0 {
		h.RequestThreshold = 3
	}
	if h.RequestThreshold < 1 {
		return fmt.Errorf("defaults.health.request_threshold must be >= 1")
	}
	c.requestThreshold = h.RequestThreshold
	if h.Cooldown == "" {
		h.Cooldown = "30s"
	}
	hc, err := time.ParseDuration(h.Cooldown)
	if err != nil {
		return fmt.Errorf("defaults.health.cooldown: %w", err)
	}
	if hc <= 0 {
		return fmt.Errorf("defaults.health.cooldown must be positive")
	}
	c.healthCooldown = hc

	// Pooled failover (DESIGN §8.2).
	if c.Defaults.Retry.MaxAttempts == 0 {
		c.Defaults.Retry.MaxAttempts = 2
	}
	if c.Defaults.Retry.MaxAttempts < 1 {
		return fmt.Errorf("defaults.retry.max_attempts must be >= 1")
	}
	c.retryMaxAttempts = c.Defaults.Retry.MaxAttempts

	// Pools are the only routing primitive (DESIGN §9): every pool carries
	// its own inline nodes, and every node is fully specified. What the
	// config lists is exactly what runs — no implicit membership, no
	// dedupe across pools.
	if len(c.Pools) == 0 {
		return fmt.Errorf("at least one pool is required")
	}
	seenPool := map[string]bool{}
	for i := range c.Pools {
		p := &c.Pools[i]
		p.Name = strings.TrimSpace(p.Name)
		if p.Name == "" {
			return fmt.Errorf("pool #%d: name is required", i)
		}
		if seenPool[p.Name] {
			return fmt.Errorf("duplicate pool name %q", p.Name)
		}
		seenPool[p.Name] = true
		p.Effort = NormalizeEffort(p.Effort)
		if p.Effort != "" && !validEfforts[p.Effort] {
			return fmt.Errorf("pool %q: effort %q is not one of none, low, medium, high, xhigh", p.Name, p.Effort)
		}
		// An empty pool is a valid transient state: the admin plane creates
		// pools before their first node exists. Routing to an empty (or
		// fully-parked) pool fails fast at runtime (pool_empty — zero
		// routable candidates), so neither can hang requests.
		if len(p.Nodes) == 0 {
			continue
		}
		seenNode := map[string]bool{}
		for j := range p.Nodes {
			n := &p.Nodes[j]
			n.Name = strings.TrimSpace(n.Name)
			if n.Name == "" {
				return fmt.Errorf("pool %q: node #%d: name is required", p.Name, j)
			}
			// Node names need only be unique within the pool: the same
			// physical node listed in two pools is two independent
			// backends (DESIGN §9 note on capacity).
			if seenNode[n.Name] {
				return fmt.Errorf("pool %q: duplicate node name %q", p.Name, n.Name)
			}
			seenNode[n.Name] = true
			if err := n.normalize(p.Name); err != nil {
				return err
			}
		}
	}

	if c.Affinity.Enabled == nil {
		c.affinityEnabled = true
	} else {
		c.affinityEnabled = *c.Affinity.Enabled
	}
	ttlStr := c.Affinity.TTL
	if ttlStr == "" {
		ttlStr = "2h"
	}
	ttl, err := time.ParseDuration(ttlStr)
	if err != nil {
		return fmt.Errorf("affinity.ttl: %w", err)
	}
	if ttl <= 0 {
		return fmt.Errorf("affinity.ttl must be positive")
	}
	c.affinityTTL = ttl
	if c.Affinity.MaxEntries == 0 {
		c.Affinity.MaxEntries = 4096
	}
	if c.Affinity.MaxEntries < 0 {
		return fmt.Errorf("affinity.max_entries must not be negative")
	}
	owd := &c.Affinity.OverflowWhenDegraded
	if owd.Enabled == nil {
		c.overflowDegraded = false // opt-in
	} else {
		c.overflowDegraded = *owd.Enabled
	}
	if owd.InflightRatio == 0 {
		owd.InflightRatio = 0.5
	}
	if math.IsNaN(owd.InflightRatio) || owd.InflightRatio <= 0 || owd.InflightRatio > 1 {
		return fmt.Errorf("affinity.overflow_when_degraded.inflight_ratio must be in (0, 1]")
	}
	c.overflowInflightRatio = owd.InflightRatio
	return nil
}

// normalize validates one node and fills in its defaults. label is the
// pool/node identity used in error messages and, at runtime, the backend ID.
func (n *Node) normalize(pool string) error {
	label := pool + "/" + n.Name
	n.Model = strings.TrimSpace(n.Model)
	if n.Model == "" {
		return fmt.Errorf("node %q: model is required", label)
	}
	n.Effort = NormalizeEffort(n.Effort)
	if n.Effort != "" && !validEfforts[n.Effort] {
		return fmt.Errorf("node %q: effort %q is not one of none, low, medium, high, xhigh", label, n.Effort)
	}
	raw := n.BaseURLs
	if len(raw) == 0 && strings.TrimSpace(n.BaseURL) != "" {
		raw = []string{n.BaseURL}
	}
	if len(raw) == 0 {
		return fmt.Errorf("node %q: base_url(s) required", label)
	}
	eps := make([]string, 0, len(raw))
	for _, r := range raw {
		ep, err := NormalizeBaseURL(r)
		if err != nil {
			return fmt.Errorf("node %q: %w", label, err)
		}
		eps = append(eps, ep)
	}
	n.endpoints = eps

	if n.MaxConcurrency < 1 {
		return fmt.Errorf("node %q: max_concurrency is required and must be >= 1", label)
	}
	if n.Weight == 0 {
		n.Weight = 1
	}
	if math.IsNaN(n.Weight) || n.Weight < 0 {
		return fmt.Errorf("node %q: weight must be positive", label)
	}
	if err := n.Compat.validate(label); err != nil {
		return err
	}
	return nil
}

// IsEnabled reports whether the node is active. The default is on: a nil
// Enabled (field omitted from YAML) means true. Setting enabled: false
// excludes the node from its pool entirely — it gets no backend instance,
// joins no routing, and is not probed (planned-maintenance parking;
// unexpected failures are the circuit breaker's job).
func (n *Node) IsEnabled() bool {
	return n.Enabled == nil || *n.Enabled
}

// NormalizeBaseURL trims a base URL, appends /v1 when missing, and
// validates scheme and host.
func NormalizeBaseURL(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	s = strings.TrimRight(s, "/")
	if s == "" {
		return "", fmt.Errorf("empty base url")
	}
	if !strings.HasSuffix(s, "/v1") {
		s += "/v1"
	}
	u, err := url.Parse(s)
	if err != nil {
		return "", fmt.Errorf("invalid base url %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("base url %q: scheme must be http or https", raw)
	}
	if u.Host == "" {
		return "", fmt.Errorf("base url %q: missing host", raw)
	}
	return s, nil
}
