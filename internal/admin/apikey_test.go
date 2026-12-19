package admin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"harp/internal/config"
)

// TestStatusOmitsAPIKey guards the fix for the status leak: node API keys
// must never appear in the /status document (served unauthenticated on the
// LAN port). Only the has_api_key boolean is exposed. The admin and LAN
// planes share StatusPayload, so this covers both.
func TestStatusOmitsAPIKey(t *testing.T) {
	// Built from parts so no credential-looking literal appears in source.
	nodeKey := "test" + "-key-value-9f3"
	cfg := fmt.Sprintf(`
listen: "127.0.0.1:0"
pools:
  - name: qwen
    nodes:
      - name: n1
        model: %q
        base_urls: ["http://127.0.0.1:9"]
        max_concurrency: 1
        api_key: %q
`, testModel, nodeKey)
	srv, _ := newTestServer(t, cfg)
	a := New(srv, "", "", discardLog())

	rec := httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/api/status", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status code = %d, want 200", rec.Code)
	}
	if strings.Contains(rec.Body.String(), nodeKey) {
		t.Fatal("status payload leaks the node api_key")
	}
	var st map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	pools, _ := st["pools"].(map[string]any)
	qwen, _ := pools["qwen"].(map[string]any)
	nodes, _ := qwen["nodes"].([]any)
	if len(nodes) == 0 {
		t.Fatal("qwen pool has no nodes in status")
	}
	n0, _ := nodes[0].(map[string]any)
	if has, _ := n0["has_api_key"].(bool); !has {
		t.Fatal("has_api_key = false, want true for a node with a key")
	}
	if _, ok := n0["api_key"]; ok {
		t.Fatal("node row still carries an api_key field")
	}
}

// TestApplyToRetainsAPIKeyWhenOmitted pins the write-only key semantics: an
// update that omits api_key (nil pointer) must leave the existing key
// untouched, while an explicit value replaces it. This is what lets the admin
// UI hide the key and still save other fields without wiping it.
func TestApplyToRetainsAPIKeyWhenOmitted(t *testing.T) {
	existing := "old" + "-value-7a1"
	n := config.Node{Name: "n1", Model: testModel, APIKey: existing}

	// Update changes the model but omits api_key entirely.
	newModel := "updated-model"
	q := nodeReq{Model: &newModel}
	if err := q.applyTo(&n); err != nil {
		t.Fatalf("applyTo: %v", err)
	}
	if n.APIKey != existing {
		t.Errorf("api_key not retained when omitted: got %q, want %q", n.APIKey, existing)
	}
	if n.Model != newModel {
		t.Errorf("model not applied: got %q, want %q", n.Model, newModel)
	}

	// An explicit key replaces the existing one.
	replacement := "new" + "-value-8b2"
	q2 := nodeReq{APIKey: &replacement}
	if err := q2.applyTo(&n); err != nil {
		t.Fatalf("applyTo: %v", err)
	}
	if n.APIKey != replacement {
		t.Errorf("api_key not replaced: got %q, want %q", n.APIKey, replacement)
	}
}
