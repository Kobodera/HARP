// Command harp runs the Harp (Home AI Routing Pool) pooling proxy.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"harp/internal/admin"
	"harp/internal/api"
	"harp/internal/config"
	"harp/internal/scheduler"
)

func main() {
	// `harp init` scaffolds a starter config and exits (no server starts).
	if len(os.Args) > 1 && os.Args[1] == "init" {
		if err := runInit(os.Args[2:]); err != nil {
			slog.Error("harp init failed", "error", err)
			os.Exit(1)
		}
		return
	}

	configPath := flag.String("config", "", "path to harp.yaml (default: ./harp.yaml or ./configs/harp.yaml)")
	adminAddr := flag.String("admin-addr", "127.0.0.1:8788", "admin plane listen address (localhost-only by default; editing power never crosses the network)")
	adminToken := flag.String("admin-token", "", "optional token for the admin plane (?token=*** or X-Admin-Token); empty = none")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	path := *configPath
	if path == "" {
		for _, cand := range []string{"harp.yaml", filepath.Join("configs", "harp.yaml")} {
			if _, err := os.Stat(cand); err == nil {
				path = cand
				break
			}
		}
	}
	if path == "" {
		log.Error("no config file found", "tried", []string{"harp.yaml", "configs/harp.yaml"},
			"hint", "pass -config <path>")
		os.Exit(1)
	}

	cfg, err := config.Load(path)
	if err != nil {
		log.Error("config load failed", "error", err)
		os.Exit(1)
	}

	sched, err := scheduler.New(cfg)
	if err != nil {
		log.Error("scheduler init failed", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := api.New(cfg, sched, log)
	srv.SetConfigPath(path)
	// Read-only fleet dashboard on the LAN-facing mux; the editable admin
	// plane (dashboard + editor + reload) binds to loopback only.
	admn := admin.New(srv, *adminAddr, *adminToken, log)
	srv.SetDashboard(admn.DashboardHandler())
	// Active health probes (DESIGN §8.1): the first probe fires immediately
	// so startup learns the fleet's truth fast; the loops run until shutdown.
	// The scheduler keeps ctx so a config reload re-arms probes on the new fleet.
	sched.SetProbeContext(ctx)
	srv.StartProbes(ctx)

	// HTTP server timeouts: ReadHeaderTimeout guards slowloris; ReadTimeout
	// bounds request-body reads; IdleTimeout reaps keep-alive connections.
	// No WriteTimeout: it is an absolute deadline over the whole response,
	// which would sever legitimate long streaming generations (DESIGN §8:
	// prefill of long agent prompts and multi-minute generations are normal
	// here). Connection count is bounded by the server's conn semaphore.
	httpSrv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 30 * time.Second,
		ReadTimeout:       5 * time.Minute, // 32 MiB max body on LAN
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		<-ctx.Done()
		log.Info("shutting down")
		shCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shCtx); err != nil {
			log.Error("shutdown", "err", err)
		}
	}()

	go func() {
		if err := admn.ListenAndServe(ctx, *adminAddr); err != nil {
			log.Error("admin plane failed", "err", err)
		}
	}()

	log.Info("harp starting",
		"config", path, "listen", cfg.Listen,
		"admin", *adminAddr,
		"pools", len(sched.Pools()), "backends", len(sched.Backends()))
	for _, b := range sched.Backends() {
		st := b.Stats()
		log.Info("backend ready",
			"id", st.ID, "endpoints", st.Endpoints, "capacity", st.Capacity,
			"weight", st.Weight, "model", st.Model)
	}

	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Error("server failed", "err", err)
		os.Exit(1)
	}
	log.Info("harp stopped")
}
