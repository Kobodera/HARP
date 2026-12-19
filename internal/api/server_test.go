package api

import (
	"testing"

	"harp/internal/backend"
)

// TestRecordDecode guards the completion_tokens json tag inside
// recordDecode: a malformed tag (missing the json: prefix) silently parsed
// as 0 and broke decode tracking for non-streaming responses. recordDecode
// must fold usage.completion_tokens into the backend's rolling decode
// estimate and return the token count.
func TestRecordDecode(t *testing.T) {
	newBackend := func() *backend.Backend {
		b, err := backend.New(backend.Params{ID: "test", Endpoints: []string{"http://x/v1"}, Model: "m", MaxConcurrency: 1})
		if err != nil {
			t.Fatalf("backend.New: %v", err)
		}
		return b
	}
	s := &Server{}

	b := newBackend()
	body := []byte(`{"usage":{"completion_tokens":42,"prompt_tokens":7}}`)
	if got := s.recordDecode(b, body, 2.0); got != 42 {
		t.Fatalf("recordDecode = %d, want 42 (completion_tokens tag regression)", got)
	}
	if tps := b.Stats().DecodeTPS; tps <= 0 {
		t.Fatalf("DecodeTPS = %v, want > 0 (RecordDecode not fed the tokens)", tps)
	}

	// No usage block -> 0 tokens, nothing recorded.
	b2 := newBackend()
	if got := s.recordDecode(b2, []byte(`{"choices":[]}`), 1.0); got != 0 {
		t.Fatalf("recordDecode without usage = %d, want 0", got)
	}
	if tps := b2.Stats().DecodeTPS; tps != 0 {
		t.Fatalf("DecodeTPS = %v, want 0 (no usage, nothing recorded)", tps)
	}
}
