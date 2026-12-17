// SPDX-License-Identifier: Apache-2.0

// Command tool-executor runs the Topology 2 asynchronous tool execution service
// bridging callers to Agent Substrate gVisor actors (via atenet-router mTLS and
// optional ateapi-http-bridge) and an optional stateless tool pod pool.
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

	"github.com/llm-d-incubation/llm-d-demos/shared/go/tracelab"
)

func main() {
	var (
		addr             = flag.String("addr", envOrDefault("TOOL_EXECUTOR_ADDR", ":8080"), "HTTP listen address")
		atespace         = flag.String("atespace", envOrDefault("ATESPACE", "topo2-agent"), "Default Agent Substrate atespace")
		atenetURL        = flag.String("atenet-url", envOrDefault("ATENET_URL", "https://atenet-router.ate-system.svc:443"), "Agent Substrate atenet-router or forwarder base URL")
		routerCertDir    = flag.String("router-cert-dir", envOrDefault("ROUTER_CERT_DIR", "/run/router-client"), "Directory containing router-ca.pem and credential-bundle.pem for SPIFFE mTLS")
		statelessPoolURL = flag.String("stateless-pool-url", envOrDefault("STATELESS_POOL_URL", ""), "Optional in-cluster stateless tool pool base URL (empty routes all tools to the session actor)")
		ateBridgeURL     = flag.String("ate-bridge-url", envOrDefault("ATE_BRIDGE_URL", ""), "Optional ateapi-http-bridge base URL for actor suspend/resume")
		ateTokenFile     = flag.String("ate-token-file", envOrDefault("ATE_TOKEN_FILE", "/var/run/ate/token"), "Projected Kubernetes service account token path for ATE API auth")
		datasetPath      = flag.String("dataset-path", envOrDefault("DATASET_PATH", ""), "Optional TraceLab replay_sessions.jsonl[.gz] path for tool latency estimation")
		controlTimeout   = flag.Duration("control-timeout", defaultControlTimeout, "Timeout for ateapi-http-bridge and callback HTTP calls")
		execTimeout      = flag.Duration("exec-timeout", defaultExecTimeout, "Timeout for individual tool executions")
	)
	flag.Parse()

	var est *tracelab.Estimator
	if trimmedPath := strings.TrimSpace(*datasetPath); trimmedPath != "" {
		loaded, err := tracelab.LoadEstimator(trimmedPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "tool-executor failed to load TraceLab dataset %q: %v\n", trimmedPath, err)
			os.Exit(2)
		}
		est = loaded
		s, r, tc := est.Stats()
		fmt.Fprintf(os.Stdout, "tool-executor loaded TraceLab estimator (%d sessions, %d rounds, %d tool calls)\n", s, r, tc)
	} else {
		est = tracelab.NewDefaultEstimator()
	}

	srv, err := NewServer(Config{
		Atespace:         *atespace,
		AtenetURL:        *atenetURL,
		RouterCertDir:    *routerCertDir,
		StatelessPoolURL: *statelessPoolURL,
		ATEBridgeURL:     *ateBridgeURL,
		ATETokenFile:     *ateTokenFile,
		Estimator:        est,
		ControlTimeout:   *controlTimeout,
		ExecTimeout:      *execTimeout,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "tool-executor config error: %v\n", err)
		os.Exit(2)
	}
	defer srv.Close()

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		fmt.Fprintf(os.Stdout, "tool-executor listening on %s (atespace=%s atenet=%s stateless=%s bridge=%s)\n",
			*addr, *atespace, *atenetURL, *statelessPoolURL, *ateBridgeURL)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case srvErr := <-errCh:
		fmt.Fprintf(os.Stderr, "tool-executor fatal error: %v\n", srvErr)
		os.Exit(1)
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
