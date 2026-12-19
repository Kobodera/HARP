package metrics

import (
	"strings"
	"testing"
)

func TestCounterRender(t *testing.T) {
	r := New()
	r.DeclareCounter("harp_requests_total", "Test counter.")
	r.Inc("harp_requests_total", map[string]string{"backend": "node-3", "model": "m"})
	r.Inc("harp_requests_total", map[string]string{"backend": "node-3", "model": "m"})
	r.Inc("harp_requests_total", map[string]string{"backend": "node-1", "model": "m"})

	out := string(r.Render())
	for _, want := range []string{
		"# HELP harp_requests_total Test counter.",
		"# TYPE harp_requests_total counter",
		`harp_requests_total{backend="node-3",model="m"} 2`,
		`harp_requests_total{backend="node-1",model="m"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q:\n%s", want, out)
		}
	}
	// Labels render sorted regardless of insertion order.
	if strings.Index(out, `backend="node-3"`) > strings.Index(out, `model="m"`) &&
		!strings.Contains(out, `{backend="node-3",model="m"}`) {
		t.Error("label order not deterministic")
	}
}

func TestLabelEscaping(t *testing.T) {
	r := New()
	r.DeclareCounter("c", "h")
	r.Inc("c", map[string]string{"weird": `a"b\c`})
	out := string(r.Render())
	if !strings.Contains(out, `weird="a\"b\\c"`) {
		t.Errorf("quoting not escaped:\n%s", out)
	}
}

func TestHistogramRender(t *testing.T) {
	r := New()
	r.DeclareHistogram("harp_request_duration_seconds", "Test histogram.", []float64{0.1, 1, 10})
	r.Observe("harp_request_duration_seconds", nil, 0.05) // ≤ 0.1
	r.Observe("harp_request_duration_seconds", nil, 0.7)  // ≤ 1
	r.Observe("harp_request_duration_seconds", nil, 100)  // +Inf only

	out := string(r.Render())
	want := []string{
		"# TYPE harp_request_duration_seconds histogram",
		`harp_request_duration_seconds_bucket{le="0.1"} 1`,
		`harp_request_duration_seconds_bucket{le="1"} 2`,
		`harp_request_duration_seconds_bucket{le="10"} 2`,
		`harp_request_duration_seconds_bucket{le="+Inf"} 3`,
		"harp_request_duration_seconds_sum 100.75",
		"harp_request_duration_seconds_count 3",
	}
	for _, w := range want {
		if !strings.Contains(out, w) {
			t.Errorf("output missing %q:\n%s", w, out)
		}
	}
}

func TestPullGaugesAndOrder(t *testing.T) {
	r := New()
	r.DeclareGauge("harp_backend_inflight", "Inflight.")
	r.AddPull(func() []Sample {
		return []Sample{
			{Name: "harp_backend_inflight", Labels: map[string]string{"backend": "b"}, Value: 3},
			{Name: "harp_uptime_seconds", Value: 42}, // undeclared → bare gauge
		}
	})
	out := string(r.Render())
	for _, want := range []string{
		"# TYPE harp_backend_inflight gauge",
		`harp_backend_inflight{backend="b"} 3`,
		"# TYPE harp_uptime_seconds gauge",
		"harp_uptime_seconds 42",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q:\n%s", want, out)
		}
	}
	// Stable across renders.
	if string(r.Render()) != out {
		t.Error("render is not deterministic")
	}
}

func TestPulledCounterSamples(t *testing.T) {
	// Pull providers may feed declared counter families (Stats-rendered
	// totals behave as counters to Prometheus).
	r := New()
	r.DeclareCounter("harp_backend_errors_total", "Errors.")
	r.AddPull(func() []Sample {
		return []Sample{{Name: "harp_backend_errors_total", Labels: map[string]string{"backend": "x"}, Value: 7}}
	})
	out := string(r.Render())
	if !strings.Contains(out, `harp_backend_errors_total{backend="x"} 7`) {
		t.Errorf("pulled counter sample missing:\n%s", out)
	}
}
