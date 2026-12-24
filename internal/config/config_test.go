package config

import (
	"os"
	"strings"
	"testing"
)

// mkPool builds a Pool with the given node names (no endpoints, no parsed
// durations — enough for the structural operations under test).
func mkPool(name string, nodes ...string) Pool {
	p := Pool{Name: name}
	for _, n := range nodes {
		p.Nodes = append(p.Nodes, Node{Name: n})
	}
	return p
}

func nodeNames(c *Config, pool string) []string {
	i := c.FindPool(pool)
	if i < 0 {
		return nil
	}
	var out []string
	for _, n := range c.Pools[i].Nodes {
		out = append(out, n.Name)
	}
	return out
}

// TestMergePoolMovesNodesAndDeletesSource: a non-empty pool merged into
// another transfers every node (in order) and deletes the source.
func TestMergePoolMovesNodesAndDeletesSource(t *testing.T) {
	c := &Config{Pools: []Pool{
		mkPool("src", "a", "b"),
		mkPool("dst", "x"),
	}}
	if err := c.MergePool("src", "dst"); err != nil {
		t.Fatalf("MergePool: %v", err)
	}
	if c.FindPool("src") >= 0 {
		t.Errorf("source pool should be deleted")
	}
	got := nodeNames(c, "dst")
	want := []string{"x", "a", "b"}
	if len(got) != len(want) {
		t.Fatalf("dest nodes = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("dest nodes = %v, want %v (order matters)", got, want)
		}
	}
}

// TestMergePoolCollisionRefusesAndLeavesConfigUntouched: the draft is a
// shared pointer, so a refused merge must not mutate anything.
func TestMergePoolCollisionRefusesAndLeavesConfigUntouched(t *testing.T) {
	c := &Config{Pools: []Pool{
		mkPool("src", "a", "b"),
		mkPool("dst", "b"), // "b" already exists in the destination
	}}
	if err := c.MergePool("src", "dst"); err == nil {
		t.Fatalf("expected a collision error, got nil")
	}
	if got := nodeNames(c, "src"); len(got) != 2 {
		t.Errorf("source should be untouched, got %v", got)
	}
	if got := nodeNames(c, "dst"); len(got) != 1 || got[0] != "b" {
		t.Errorf("destination should be untouched, got %v", got)
	}
}

// TestMergePoolErrors covers the guard clauses.
func TestMergePoolErrors(t *testing.T) {
	c := &Config{Pools: []Pool{mkPool("a"), mkPool("b")}}
	if err := c.MergePool("a", "a"); err == nil {
		t.Errorf("same-pool merge should error")
	}
	if err := c.MergePool("nope", "b"); err == nil {
		t.Errorf("missing source should error")
	}
	if err := c.MergePool("a", "nope"); err == nil {
		t.Errorf("missing destination should error")
	}
}

// TestValidEffort checks the exported effort validator. Matching is
// case-insensitive and trims surrounding whitespace, so "Low" and " high "
// are accepted; NormalizeEffort canonicalizes them for storage.
func TestValidEffort(t *testing.T) {
	for _, ok := range []string{"none", "low", "medium", "high", "xhigh"} {
		if !ValidEffort(ok) {
			t.Errorf("ValidEffort(%q) = false, want true", ok)
		}
	}
	// Case and whitespace variants are valid.
	for _, ok := range []string{"LOW", "High", "  low  ", "XHIGH", "None"} {
		if !ValidEffort(ok) {
			t.Errorf("ValidEffort(%q) = false, want true (case-insensitive)", ok)
		}
	}
	for _, bad := range []string{"", "off", "ultra", "max", "lOW2"} {
		if ValidEffort(bad) {
			t.Errorf("ValidEffort(%q) = true, want false", bad)
		}
	}
	// NormalizeEffort canonicalizes to the stored form.
	for in, want := range map[string]string{
		"LOW": "low", " High ": "high", "XHIGH": "xhigh", "": "", "  low ": "low",
	} {
		if got := NormalizeEffort(in); got != want {
			t.Errorf("NormalizeEffort(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestLoadNormalizesEffortCase: effort typed in any case is accepted and
// stored lowercase, on BOTH the pool and node paths. These two used to
// diverge — the node path normalized while the pool path validated
// case-sensitively, so "LOW" worked via the admin API but was rejected in a
// config file. Guard both together so the asymmetry cannot return.
func TestLoadNormalizesEffortCase(t *testing.T) {
	const yamlDoc = `
listen: "127.0.0.1:0"
pools:
  - name: upper-pool
    effort: HIGH
    nodes:
      - name: n1
        model: m
        base_urls: ["http://127.0.0.1:1/v1"]
        max_concurrency: 1
        effort: XHIGH
      - name: n2
        model: m
        base_urls: ["http://127.0.0.1:2/v1"]
        max_concurrency: 1
        effort: " Low "
`
	dir := t.TempDir()
	path := dir + "/harp.yaml"
	if err := os.WriteFile(path, []byte(yamlDoc), 0o644); err != nil {
		t.Fatal(err)
	}

	c, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := c.Pools[0].Effort; got != "high" {
		t.Errorf("pool effort = %q, want %q (config load must normalize case)", got, "high")
	}
	if got := c.Pools[0].Nodes[0].Effort; got != "xhigh" {
		t.Errorf("node n1 effort = %q, want %q", got, "xhigh")
	}
	if got := c.Pools[0].Nodes[1].Effort; got != "low" {
		t.Errorf("node n2 effort = %q, want %q (trim + lowercase)", got, "low")
	}

	// An invalid pool effort is still rejected — normalization must not turn
	// into blanket acceptance.
	badDoc := strings.Replace(yamlDoc, `    effort: HIGH`, `    effort: bogus`, 1)
	badPath := dir + "/bad.yaml"
	if err := os.WriteFile(badPath, []byte(badDoc), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(badPath); err == nil {
		t.Error("Load accepted an invalid pool effort; want an error")
	}
}

// TestSaveRoundTripsPoolFields: Save must write pool DisplayName and Effort
// back to disk. forSave used to copy only Name, so both fields were dropped
// on save — the write reported success but a restart silently lost them.
func TestSaveRoundTripsPoolFields(t *testing.T) {
	const yamlDoc = `
listen: "127.0.0.1:0"
pools:
  - name: p
    display_name: My Pool
    effort: low
    nodes:
      - name: n1
        model: m
        base_urls: ["http://127.0.0.1:1/v1"]
        max_concurrency: 1
`
	dir := t.TempDir()
	src, dst := dir+"/in.yaml", dir+"/out.yaml"
	if err := os.WriteFile(src, []byte(yamlDoc), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := Load(src)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := c.Save(dst); err != nil {
		t.Fatalf("Save: %v", err)
	}
	c2, err := Load(dst)
	if err != nil {
		t.Fatalf("Load after save: %v", err)
	}
	if got := c2.Pools[0].DisplayName; got != "My Pool" {
		t.Errorf("DisplayName after round-trip = %q, want %q", got, "My Pool")
	}
	if got := c2.Pools[0].Effort; got != "low" {
		t.Errorf("Effort after round-trip = %q, want %q", got, "low")
	}
}
