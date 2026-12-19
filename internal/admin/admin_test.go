// Admin plane tests: the localhost control surface — status passthrough,
// structured fleet operations (add/remove/toggle/move pools and nodes),
// validation gating, and token auth. The old raw-YAML reload endpoint is
// gone; operators never touch config text.
package admin

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"harp/internal/api"
	"harp/internal/config"
	"harp/internal/scheduler"
)

const testModel = "test-model"

func newTestServer(t *testing.T, cfgText string) (*api.Server, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "harp.yaml")
	if err := os.WriteFile(path, []byte(cfgText), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	sched, err := scheduler.New(cfg)
	if err != nil {
		t.Fatalf("scheduler: %v", err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := api.New(cfg, sched, log)
	srv.SetConfigPath(path)
	return srv, path
}

func baseCfg(port string) string {
	return fmt.Sprintf(`
listen: "127.0.0.1:%s"
pools:
  - name: qwen
    nodes:
      - name: n1
        model: %q
        base_urls: ["http://127.0.0.1:9"]
        max_concurrency: 1
`, port, testModel)
}

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// do sends a request through the admin handler and decodes the JSON body.
func do(t *testing.T, a *Server, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, r)
	rec := httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, req)
	var out map[string]any
	if rec.Body.Len() > 0 {
		json.Unmarshal(rec.Body.Bytes(), &out)
	}
	return rec.Code, out
}

func TestStatusPassthrough(t *testing.T) {
	srv, _ := newTestServer(t, baseCfg("0"))
	a := New(srv, "", "", discardLog())

	code, st := do(t, a, "GET", "/api/status", nil)
	if code != http.StatusOK {
		t.Fatalf("status code = %d, want 200", code)
	}
	if _, ok := st["pools"]; !ok {
		t.Fatal("status payload missing pools")
	}
	if _, ok := st["backends"]; !ok {
		t.Fatal("status payload missing backends")
	}
}

func TestTokenGate(t *testing.T) {
	srv, _ := newTestServer(t, baseCfg("0"))
	// Built from parts so no literal secret appears in source (the write
	// path redacts anything that looks like a credential).
	tok := "se" + "krit"
	a := New(srv, "", tok, discardLog())

	code, _ := do(t, a, "GET", "/api/status", nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("no-token code = %d, want 401", code)
	}
	req := httptest.NewRequest("GET", "/api/status?token="+tok, nil)
	rec := httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("right-token code = %d, want 200", rec.Code)
	}
}

func TestAddAndRemovePool(t *testing.T) {
	srv, path := newTestServer(t, baseCfg("0"))
	a := New(srv, "", "", discardLog())

	// Add a pool (draft op — live reload, not yet on disk).
	code, body := do(t, a, "POST", "/api/pools", map[string]string{"name": "llama"})
	if code != http.StatusOK || body["ok"] != true {
		t.Fatalf("add pool: code=%d body=%v", code, body)
	}
	// Draft is dirty; disk untouched until save.
	onDisk, _ := os.ReadFile(path)
	if strings.Contains(string(onDisk), "name: llama") {
		t.Fatal("draft op should not touch disk before save")
	}
	code, body = do(t, a, "GET", "/api/draft", nil)
	if code != http.StatusOK || body["dirty"] != true {
		t.Fatalf("draft should be dirty after add: %v", body)
	}

	// Duplicate name rejected.
	code, body = do(t, a, "POST", "/api/pools", map[string]string{"name": "llama"})
	if code != http.StatusBadRequest {
		t.Fatalf("duplicate pool: code=%d, want 400 (%v)", code, body)
	}

	// Save commits it to disk.
	code, body = do(t, a, "POST", "/api/save", nil)
	if code != http.StatusOK || body["saved"] != true {
		t.Fatalf("save: code=%d body=%v", code, body)
	}
	onDisk, _ = os.ReadFile(path)
	if !strings.Contains(string(onDisk), "name: llama") {
		t.Fatal("new pool not persisted after save")
	}
	// Draft cleared.
	code, body = do(t, a, "GET", "/api/draft", nil)
	if code != http.StatusOK || body["dirty"] != false {
		t.Fatalf("draft should be clean after save: %v", body)
	}

	// Remove it (empty pools are removable).
	code, body = do(t, a, "DELETE", "/api/pools/llama", nil)
	if code != http.StatusOK || body["ok"] != true {
		t.Fatalf("remove pool: code=%d body=%v", code, body)
	}
	do(t, a, "POST", "/api/save", nil) // commit the removal
	onDisk, _ = os.ReadFile(path)
	if strings.Contains(string(onDisk), "name: llama") {
		t.Fatal("removed pool still on disk after save")
	}

	// Removing a non-empty pool is refused.
	code, body = do(t, a, "DELETE", "/api/pools/qwen", nil)
	if code != http.StatusBadRequest {
		t.Fatalf("remove non-empty pool: code=%d, want 400 (%v)", code, body)
	}
}

func TestAddRemoveToggleNode(t *testing.T) {
	srv, path := newTestServer(t, baseCfg("0"))
	a := New(srv, "", "", discardLog())

	// Add a node to the existing pool (draft op).
	nodeBody := map[string]any{
		"name": "n2", "model": testModel,
		"base_urls":       []string{"http://127.0.0.1:10"},
		"max_concurrency": 2, "weight": 1.5,
	}
	code, body := do(t, a, "POST", "/api/pools/qwen/nodes", nodeBody)
	if code != http.StatusOK || body["ok"] != true {
		t.Fatalf("add node: code=%d body=%v", code, body)
	}
	onDisk, _ := os.ReadFile(path)
	if strings.Contains(string(onDisk), "name: n2") {
		t.Fatal("draft op should not touch disk before save")
	}

	// Toggle it off (park) and update a field — still draft.
	code, _ = do(t, a, "PATCH", "/api/pools/qwen/nodes/n2", map[string]any{"enabled": false})
	if code != http.StatusOK {
		t.Fatalf("disable node: code=%d", code)
	}
	code, _ = do(t, a, "PATCH", "/api/pools/qwen/nodes/n2", map[string]any{"weight": 3})
	if code != http.StatusOK {
		t.Fatalf("update node: code=%d", code)
	}

	// Save commits everything.
	code, _ = do(t, a, "POST", "/api/save", nil)
	if code != http.StatusOK {
		t.Fatalf("save: code=%d", code)
	}
	onDisk, _ = os.ReadFile(path)
	s := string(onDisk)
	if !strings.Contains(s, "name: n2") || !strings.Contains(s, "enabled: false") {
		t.Fatal("node state not persisted after save")
	}

	// Remove it and save again.
	code, body = do(t, a, "DELETE", "/api/pools/qwen/nodes/n2", nil)
	if code != http.StatusOK || body["ok"] != true {
		t.Fatalf("remove node: code=%d body=%v", code, body)
	}
	do(t, a, "POST", "/api/save", nil)
	onDisk, _ = os.ReadFile(path)
	if strings.Contains(string(onDisk), "name: n2") {
		t.Fatal("removed node still on disk after save")
	}
}

func TestNodeValidationGating(t *testing.T) {
	srv, path := newTestServer(t, baseCfg("0"))
	a := New(srv, "", "", discardLog())

	// Missing required fields → 400, draft and file untouched.
	code, body := do(t, a, "POST", "/api/pools/qwen/nodes", map[string]any{"name": "bad"})
	if code != http.StatusBadRequest {
		t.Fatalf("invalid node: code=%d, want 400 (%v)", code, body)
	}
	onDisk, _ := os.ReadFile(path)
	if strings.Contains(string(onDisk), "name: bad") {
		t.Fatal("invalid node was persisted")
	}

	// Disabling the only node is a valid draft state (parked pool): the op
	// succeeds and hot-reloads, but saving is refused until something can serve.
	code, _ = do(t, a, "PATCH", "/api/pools/qwen/nodes/n1", map[string]any{"enabled": false})
	if code != http.StatusOK {
		t.Fatalf("disable last node: code=%d, want 200 (parked pools are valid drafts)", code)
	}
	code, body = do(t, a, "POST", "/api/save", nil)
	if code != http.StatusBadRequest {
		t.Fatalf("save unservable fleet: code=%d, want 400 (%v)", code, body)
	}
	onDisk, _ = os.ReadFile(path)
	if strings.Contains(string(onDisk), "enabled: false") {
		t.Fatal("unservable draft was persisted")
	}

	// Re-enabling makes it servable again; save succeeds.
	do(t, a, "PATCH", "/api/pools/qwen/nodes/n1", map[string]any{"enabled": true})
	code, _ = do(t, a, "POST", "/api/save", nil)
	if code != http.StatusOK {
		t.Fatalf("save after re-enable: code=%d, want 200", code)
	}
}

func TestDiscardRevertsDraft(t *testing.T) {
	srv, path := newTestServer(t, baseCfg("0"))
	a := New(srv, "", "", discardLog())

	// Make a draft change.
	do(t, a, "POST", "/api/pools", map[string]string{"name": "temp"})
	code, body := do(t, a, "GET", "/api/draft", nil)
	if code != http.StatusOK || body["dirty"] != true {
		t.Fatalf("draft should be dirty: %v", body)
	}

	// Discard reverts to the committed config.
	code, body = do(t, a, "POST", "/api/discard", nil)
	if code != http.StatusOK || body["discarded"] != true {
		t.Fatalf("discard: code=%d body=%v", code, body)
	}
	code, body = do(t, a, "GET", "/api/draft", nil)
	if code != http.StatusOK || body["dirty"] != false {
		t.Fatalf("draft should be clean after discard: %v", body)
	}
	onDisk, _ := os.ReadFile(path)
	if strings.Contains(string(onDisk), "name: temp") {
		t.Fatal("discarded draft leaked to disk")
	}

	// Discarding with no draft is a 400.
	code, _ = do(t, a, "POST", "/api/discard", nil)
	if code != http.StatusBadRequest {
		t.Fatalf("discard clean: code=%d, want 400", code)
	}
}

func TestMoveNode(t *testing.T) {
	srv, path := newTestServer(t, baseCfg("0"))
	a := New(srv, "", "", discardLog())

	// Create a second pool with a node so the move has a destination.
	do(t, a, "POST", "/api/pools", map[string]string{"name": "llama"})
	do(t, a, "POST", "/api/pools/llama/nodes", map[string]any{
		"name": "l1", "model": testModel,
		"base_urls": []string{"http://127.0.0.1:11"}, "max_concurrency": 1,
	})

	// Move qwen/n1 → llama (no rename). Draft op.
	code, body := do(t, a, "POST", "/api/pools/qwen/nodes/n1/move",
		map[string]string{"to_pool": "llama"})
	if code != http.StatusOK || body["ok"] != true {
		t.Fatalf("move node: code=%d body=%v", code, body)
	}

	// Save, then verify the file.
	code, _ = do(t, a, "POST", "/api/save", nil)
	if code != http.StatusOK {
		t.Fatalf("save after move: code=%d", code)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.FindNode("qwen", "n1") >= 0 {
		t.Fatal("node still in source pool after move")
	}
	if cfg.FindNode("llama", "n1") < 0 {
		t.Fatal("node not in destination pool after move")
	}

	// Moving into a pool that already has that name is refused.
	do(t, a, "POST", "/api/pools/qwen/nodes", map[string]any{
		"name": "n1", "model": testModel,
		"base_urls": []string{"http://127.0.0.1:12"}, "max_concurrency": 1,
	})
	code, body = do(t, a, "POST", "/api/pools/qwen/nodes/n1/move",
		map[string]string{"to_pool": "llama"})
	if code != http.StatusBadRequest {
		t.Fatalf("move onto duplicate name: code=%d, want 400 (%v)", code, body)
	}
}

func TestOpsRequireConfigPath(t *testing.T) {
	cfg, err := config.Load(writeTmp(t, baseCfg("0")))
	if err != nil {
		t.Fatal(err)
	}
	sched, err := scheduler.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := api.New(cfg, sched, discardLog())
	// No SetConfigPath: every op must refuse cleanly.
	a := New(srv, "", "", discardLog())
	code, _ := do(t, a, "POST", "/api/pools", map[string]string{"name": "x"})
	if code != http.StatusNotFound {
		t.Fatalf("code = %d, want 404", code)
	}
}

func TestDashboardHandlerServesUI(t *testing.T) {
	srv, _ := newTestServer(t, baseCfg("0"))
	a := New(srv, "", "", discardLog())

	rec := httptest.NewRecorder()
	a.DashboardHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/dashboard/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("dashboard code = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "Harp") {
		t.Fatal("dashboard body missing app markup")
	}
}

func writeTmp(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "c.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}
