// SPDX-License-Identifier: Apache-2.0

// Command infer-gateway runs the Topology 2 Inference Gateway Adapter bridging
// chat-gateway and local CLI harnesses to llm-d EPP / vLLM via HTTP and
// real-time Qwen/Qwen3-32B SSE streaming with Frame-1 early tool_call notifications.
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
		addr             = flag.String("addr", envOrDefault("INFER_GATEWAY_ADDR", ":8080"), "HTTP listen address")
		directStreamURL  = flag.String("direct-stream-url", envOrDefault("DIRECT_STREAM_URL", "http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80"), "Upstream llm-d EPP or AI Model Gateway base URL for SSE streaming Frame-1 detection and KV prefetch")
		upstreamAPIKey   = flag.String("upstream-api-key", envOrDefault("AI_GATEWAY_API_KEY", ""), "Optional default Bearer token forwarded to --direct-stream-url when incoming requests omit Authorization and apikey headers")
		defaultModel     = flag.String("default-model", envOrDefault("DEFAULT_MODEL", "Qwen/Qwen3-32B"), "Default model name when omitted from request")
		datasetPath      = flag.String("dataset-path", envOrDefault("DATASET_PATH", ""), "Optional TraceLab replay_sessions.jsonl[.gz] path for LLM wait estimation")
		kvOffloadEnabled = flag.Bool("kv-offload-enabled", true, "Initial vLLM OffloadingConnector KV offload toggle (also controllable via POST /v1alpha/config)")
		requestTimeout   = flag.Duration("request-timeout", defaultRequestTimeout, "Per-request inference deadline and stream timeout")
	)
	flag.Parse()

	var est *tracelab.Estimator
	if trimmedPath := strings.TrimSpace(*datasetPath); trimmedPath != "" {
		loaded, err := tracelab.LoadEstimator(trimmedPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "infer-gateway failed to load TraceLab dataset %q: %v\n", trimmedPath, err)
			os.Exit(2)
		}
		est = loaded
		s, r, tc := est.Stats()
		fmt.Fprintf(os.Stdout, "infer-gateway loaded TraceLab estimator (%d sessions, %d rounds, %d tool calls)\n", s, r, tc)
	} else {
		est = tracelab.NewDefaultEstimator()
	}

	srv, err := NewServer(Config{
		DirectStreamURL:  *directStreamURL,
		UpstreamAPIKey:   *upstreamAPIKey,
		DefaultModel:     *defaultModel,
		Estimator:        est,
		KVOffloadEnabled: *kvOffloadEnabled,
		RequestTimeout:   *requestTimeout,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "infer-gateway config error: %v\n", err)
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
		fmt.Fprintf(os.Stdout, "infer-gateway listening on %s (direct_stream=%s)\n",
			*addr, *directStreamURL)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case srvErr := <-errCh:
		fmt.Fprintf(os.Stderr, "infer-gateway fatal error: %v\n", srvErr)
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
