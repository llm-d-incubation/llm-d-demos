// SPDX-License-Identifier: Apache-2.0

// Command exec-actor runs the real Topology 2 tool execution server inside both
// Agent Substrate gVisor actors (--mode=actor) and the stateless Kubernetes pod
// pool (--mode=stateless).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	var (
		addr         = flag.String("addr", envOrDefault("EXEC_ACTOR_ADDR", ":80"), "Primary HTTP listen address")
		readyAddr    = flag.String("ready-addr", envOrDefault("EXEC_ACTOR_READY_ADDR", ""), "Optional secondary readiness HTTP listen address (e.g. :8081)")
		mode         = flag.String("mode", envOrDefault("EXEC_ACTOR_MODE", "actor"), "Execution mode: actor | stateless")
		workspaceDir = flag.String("workspace-dir", envOrDefault("WORKSPACE_DIR", "/workspace"), "Workspace root directory for stateful actor tools")
		execTimeout  = flag.Duration("exec-timeout", defaultExecTimeout, "Default per-tool execution timeout")
	)
	flag.Parse()

	srv, err := NewServer(Config{
		Mode:         Mode(strings.ToLower(strings.TrimSpace(*mode))),
		WorkspaceDir: *workspaceDir,
		DefaultWait:  *execTimeout,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "exec-actor config error: %v\n", err)
		os.Exit(2)
	}

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      maxExecTimeout + 15*time.Second,
		IdleTimeout:       120 * time.Second,
	}

	var readySrv *http.Server
	if trimmedReady := strings.TrimSpace(*readyAddr); trimmedReady != "" && trimmedReady != strings.TrimSpace(*addr) {
		readyMux := http.NewServeMux()
		readyMux.HandleFunc("GET /ready", srv.handleReady)
		readyMux.HandleFunc("GET /healthz", srv.handleReady)
		readyMux.HandleFunc("GET /readyz", srv.handleReady)
		readySrv = &http.Server{
			Addr:              trimmedReady,
			Handler:           readyMux,
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      10 * time.Second,
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 2)
	go func() {
		fmt.Fprintf(os.Stdout, "exec-actor listening on %s (mode=%s workspace=%s)\n", *addr, *mode, *workspaceDir)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("primary server: %w", err)
		}
	}()
	if readySrv != nil {
		go func() {
			fmt.Fprintf(os.Stdout, "exec-actor ready probe listening on %s\n", readySrv.Addr)
			if err := readySrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- fmt.Errorf("ready server: %w", err)
			}
		}()
	}

	select {
	case <-ctx.Done():
	case srvErr := <-errCh:
		fmt.Fprintf(os.Stderr, "exec-actor fatal error: %v\n", srvErr)
		os.Exit(1)
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
	if readySrv != nil {
		_ = readySrv.Shutdown(shutCtx)
	}
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
