// Package metrics provides a dependency-free Prometheus text exposition
// registry: pushed counters and histograms plus pull-sampled gauges,
// rendered in the standard text format (version 0.0.4). Harp keeps
// its dependency surface at exactly one module (yaml.v3); this covers the
// metric shapes §10 of DESIGN.md specifies.
package metrics

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Sample is one rendered metric sample (used by pull providers).
type Sample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

type kind int

const (
	kindCounter kind = iota
	kindGauge
	kindHistogram
)

func (k kind) String() string {
	switch k {
	case kindCounter:
		return "counter"
	case kindGauge:
		return "gauge"
	default:
		return "histogram"
	}
}

type family struct {
	name    string
	help    string
	kind    kind
	buckets []float64 // histogram upper bounds, sorted; +Inf implied
}

type hist struct {
	labels map[string]string
	counts []uint64 // per-bucket (not cumulative); last slot is +Inf
	sum    float64
	count  uint64
}

// Registry collects metric samples and renders them for scraping.
type Registry struct {
	mu       sync.Mutex
	families []family
	index    map[string]int
	counts   map[string]map[string]float64 // counter name -> labelkey -> value
	hists    map[string]map[string]*hist   // histogram name -> labelkey -> hist
	pulls    []func() []Sample
}

// New builds an empty registry.
func New() *Registry {
	return &Registry{
		index:  map[string]int{},
		counts: map[string]map[string]float64{},
		hists:  map[string]map[string]*hist{},
	}
}

// DeclareCounter registers a counter family (idempotent).
func (r *Registry) DeclareCounter(name, help string) {
	r.declare(family{name: name, help: help, kind: kindCounter})
}

// DeclareGauge registers a gauge family (idempotent).
func (r *Registry) DeclareGauge(name, help string) {
	r.declare(family{name: name, help: help, kind: kindGauge})
}

// DeclareHistogram registers a histogram family with the given upper
// bounds (the +Inf bucket is implied; idempotent).
func (r *Registry) DeclareHistogram(name, help string, buckets []float64) {
	sorted := append([]float64(nil), buckets...)
	sort.Float64s(sorted)
	r.declare(family{name: name, help: help, kind: kindHistogram, buckets: sorted})
}

func (r *Registry) declare(f family) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.index[f.name]; ok {
		return
	}
	r.index[f.name] = len(r.families)
	r.families = append(r.families, f)
}

// Inc adds 1 to a counter sample.
func (r *Registry) Inc(name string, labels map[string]string) {
	r.Add(name, labels, 1)
}

// Add adds delta to a counter sample.
func (r *Registry) Add(name string, labels map[string]string, delta float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.counts[name]
	if m == nil {
		m = map[string]float64{}
		r.counts[name] = m
	}
	m[renderLabels(labels)] += delta
}

// Observe records v in the named histogram sample. Unknown or non-
// histogram names are ignored (wiring mistakes stay silent at runtime).
func (r *Registry) Observe(name string, labels map[string]string, v float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fi, ok := r.index[name]
	if !ok || r.families[fi].kind != kindHistogram {
		return
	}
	m := r.hists[name]
	if m == nil {
		m = map[string]*hist{}
		r.hists[name] = m
	}
	key := renderLabels(labels)
	h := m[key]
	if h == nil {
		h = &hist{labels: labels, counts: make([]uint64, len(r.families[fi].buckets)+1)}
		m[key] = h
	}
	h.sum += v
	h.count++
	for i, bnd := range r.families[fi].buckets {
		if v <= bnd {
			h.counts[i]++
			break
		}
	}
	h.counts[len(h.counts)-1]++ // +Inf always catches
}

// AddPull registers a provider sampled at render time. Providers may
// return samples for declared families (gauges and counters alike) or for
// undeclared names (rendered as bare gauges).
func (r *Registry) AddPull(fn func() []Sample) {
	r.mu.Lock()
	r.pulls = append(r.pulls, fn)
	r.mu.Unlock()
}

// Render produces the full exposition in a stable order: declared
// families first (declaration order), then any pulled-only families.
func (r *Registry) Render() []byte {
	r.mu.Lock()
	pulled := map[string][]Sample{}
	pullOrder := []string{}
	for _, fn := range r.pulls {
		for _, s := range fn() {
			if _, seen := pulled[s.Name]; !seen {
				pullOrder = append(pullOrder, s.Name)
			}
			pulled[s.Name] = append(pulled[s.Name], s)
		}
	}

	var b strings.Builder
	for _, f := range r.families {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n", f.name, f.help, f.name, f.kind)
		switch f.kind {
		case kindCounter:
			for key, v := range r.counts[f.name] {
				fmt.Fprintf(&b, "%s%s %s\n", f.name, key, formatFloat(v))
			}
			for _, s := range pulled[f.name] {
				fmt.Fprintf(&b, "%s%s %s\n", f.name, renderLabels(s.Labels), formatFloat(s.Value))
			}
		case kindGauge:
			for _, s := range pulled[f.name] {
				fmt.Fprintf(&b, "%s%s %s\n", f.name, renderLabels(s.Labels), formatFloat(s.Value))
			}
		case kindHistogram:
			for _, h := range r.hists[f.name] {
				cum := uint64(0)
				for i, bnd := range f.buckets {
					cum += h.counts[i]
					le := strconv.FormatFloat(bnd, 'g', -1, 64)
					fmt.Fprintf(&b, "%s_bucket%s %d\n", f.name, withLe(h.labels, le), cum)
				}
				// The +Inf slot holds the total (every sample lands there
				// exactly once), so it renders as-is, not cumulatively.
				fmt.Fprintf(&b, "%s_bucket%s %d\n", f.name, withLe(h.labels, "+Inf"), h.counts[len(f.buckets)])
				fmt.Fprintf(&b, "%s_sum%s %s\n", f.name, renderLabels(h.labels), formatFloat(h.sum))
				fmt.Fprintf(&b, "%s_count%s %d\n", f.name, renderLabels(h.labels), h.count)
			}
		}
	}
	for _, name := range pullOrder {
		if _, declared := r.index[name]; declared {
			continue
		}
		fmt.Fprintf(&b, "# TYPE %s gauge\n", name)
		for _, s := range pulled[name] {
			fmt.Fprintf(&b, "%s%s %s\n", name, renderLabels(s.Labels), formatFloat(s.Value))
		}
	}
	r.mu.Unlock()
	return []byte(b.String())
}

// withLe renders a histogram bucket's label set with le=<v> appended.
func withLe(labels map[string]string, le string) string {
	merged := make(map[string]string, len(labels)+1)
	for k, v := range labels {
		merged[k] = v
	}
	merged["le"] = le
	return renderLabels(merged)
}

// renderLabels renders a sorted, quoted label set: {a="1",b="2"} or "".
func renderLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%q", k, labels[k]))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}
