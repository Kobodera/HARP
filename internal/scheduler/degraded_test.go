package scheduler

import (
	"testing"

	"harp/internal/backend"
)

// TestDegradedFlag covers the congestion-only overflow decision: a backend
// is degraded when inflight/capacity ≥ inflightRatio.
func TestDegradedFlag(t *testing.T) {
	cases := []struct {
		name          string
		st            backend.Stats
		inflightRatio float64
		want          bool
	}{
		{"idle wide node", backend.Stats{Inflight: 0, Capacity: 5}, 0.5, false},
		{"congested wide node", backend.Stats{Inflight: 3, Capacity: 5}, 0.5, true},
		{"exactly at inflight ratio", backend.Stats{Inflight: 1, Capacity: 2}, 0.5, true},
		{"just below ratio", backend.Stats{Inflight: 1, Capacity: 3}, 0.5, false},
		{"single slot idle", backend.Stats{Inflight: 0, Capacity: 1}, 0.5, false},
		{"single slot busy", backend.Stats{Inflight: 1, Capacity: 1}, 0.5, true},
		{"zero capacity", backend.Stats{Inflight: 0, Capacity: 0}, 0.5, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := degradedFlag(c.st, c.inflightRatio); got != c.want {
				t.Errorf("degradedFlag(inflight=%d cap=%d) = %v, want %v",
					c.st.Inflight, c.st.Capacity, got, c.want)
			}
		})
	}
}
