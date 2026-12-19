package main

import (
	"fmt"
	"log/slog"
	"os"
)

// starterConfig is the minimal harp.yaml written by `harp init`. It is a valid,
// bootable config with a single placeholder node; edit it (or manage everything
// from the dashboard at http://127.0.0.1:8788) to add your real fleet.
const starterConfig = `listen: ":8787"

# Pools are the only routing primitive: a request's "model" field names a pool.
# Replace the placeholder node below with your own inference servers, or manage
# everything from the dashboard at http://127.0.0.1:8788 once harp is running.
# See configs/harp.example.yaml for the full set of options.
pools:
  - name: mypool
    nodes:
      - name: gpu-1
        model: my-model                            # model id your server exposes
        base_urls: ["http://192.0.2.10:8080/v1"]  # <- your llama.cpp / vLLM server
        max_concurrency: 2
        weight: 100
`

// runInit scaffolds a starter harp.yaml and exits. Usage: harp init [path]
func runInit(args []string) error {
	path := "harp.yaml"
	if len(args) > 0 && args[0] != "" {
		path = args[0]
	}
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("%s already exists; remove it first or pass a different path", path)
	}
	if err := os.WriteFile(path, []byte(starterConfig), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	slog.Info("wrote starter config",
		"path", path,
		"next", "edit it for your fleet, then run: harp   (dashboard: http://127.0.0.1:8788)")
	return nil
}
