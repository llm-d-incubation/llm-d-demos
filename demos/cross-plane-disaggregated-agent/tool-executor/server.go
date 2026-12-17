// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/llm-d-incubation/llm-d-demos/shared/go/tracelab"
)

const (
	defaultMaxBodyBytes   = 4 << 20
	defaultControlTimeout = 30 * time.Second
	defaultExecTimeout    = 120 * time.Second

	headerTargetActor      = "Ate-Target-Actor"
	headerSessionID        = "X-Agent-Session-Id"
	headerLegacySessionID  = "X-Session-Id"
	headerActorName        = "X-Actor-Name"
	headerToolWaitEstimate = "X-Tool-Wait-Estimate-Ms"
	headerToolQueueDepth   = "X-Tool-Queue-Depth"
	headerToolStateful     = "X-Tool-Stateful"
	headerToolRouteTarget  = "X-Tool-Route-Target"
)

var validResourceNameRE = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)

// Config configures the Topology 2 async tool-executor service.
type Config struct {
	Atespace         string
	AtenetURL        string
	RouterCertDir    string
	StatelessPoolURL string
	ATEBridgeURL     string
	ATETokenFile     string
	Estimator        *tracelab.Estimator
	MaxBodyBytes     int64
	ControlTimeout   time.Duration
	ExecTimeout      time.Duration
	AtenetClient     *http.Client
	HTTPClient       *http.Client
}

// ToolExecRequest describes an async tool execution request.
type ToolExecRequest struct {
	RequestID   string            `json:"request_id"`
	SessionID   string            `json:"session_id"`
	ActorID     string            `json:"actor_id,omitempty"`
	ActorRole   string            `json:"actor_role,omitempty"`
	TurnIndex   int               `json:"turn_index"`
	ToolName    string            `json:"tool_name"`
	ArgsJSON    string            `json:"args_json,omitempty"`
	CallbackURL string            `json:"callback_url"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// ToolExecResult describes an async tool execution callback payload.
type ToolExecResult struct {
	RequestID       string  `json:"request_id"`
	SessionID       string  `json:"session_id"`
	ActorID         string  `json:"actor_id,omitempty"`
	TurnIndex       int     `json:"turn_index"`
	ToolName        string  `json:"tool_name"`
	RouteTarget     string  `json:"route_target,omitempty"`
	Stateful        bool    `json:"stateful"`
	NodeAffinityHit bool    `json:"node_affinity_hit,omitempty"`
	ExecDurationMs  float64 `json:"exec_duration_ms,omitempty"`
	WakeWaitMs      float64 `json:"wake_wait_ms,omitempty"`
	WasPrewarmed    bool    `json:"was_prewarmed,omitempty"`
	Output          string  `json:"output,omitempty"`
	ErrorMessage    string  `json:"error_message,omitempty"`
}

// ActorActionRequest describes an actor suspend/prewarm control request.
type ActorActionRequest struct {
	SessionID string `json:"session_id,omitempty"`
	Reason    string `json:"reason,omitempty"`
	ToolName  string `json:"tool_name,omitempty"`
	TurnIndex int    `json:"turn_index,omitempty"`
}

// SessionStateRequest describes a session lifecycle state change request.
type SessionStateRequest struct {
	State     string `json:"state"`
	ActorID   string `json:"actor_id,omitempty"`
	ActorRole string `json:"actor_role,omitempty"`
	TurnIndex int    `json:"turn_index,omitempty"`
	Reason    string `json:"reason,omitempty"`
	Source    string `json:"source,omitempty"`
}

// AutoscalerSignals describes queue depth and replica recommendations.
type AutoscalerSignals struct {
	InferQueueDepth         int  `json:"infer_queue_depth"`
	ToolQueueDepth          int  `json:"tool_queue_depth"`
	PeakInferQueueDepth     int  `json:"peak_infer_queue_depth"`
	PeakToolQueueDepth      int  `json:"peak_tool_queue_depth"`
	RecommendedGPUReplicas  int  `json:"recommended_gpu_replicas"`
	RecommendedActorWorkers int  `json:"recommended_actor_workers"`
	InferDegraded           bool `json:"infer_degraded,omitempty"`
	ToolDegraded            bool `json:"tool_degraded,omitempty"`
}

type actorExecPayload struct {
	RequestID string `json:"request_id"`
	SessionID string `json:"session_id,omitempty"`
	ToolName  string `json:"tool_name"`
	ArgsJSON  string `json:"args_json,omitempty"`
	TimeoutMs int    `json:"timeout_ms,omitempty"`
}

type actorExecResponse struct {
	RequestID string  `json:"request_id"`
	ToolName  string  `json:"tool_name"`
	Mode      string  `json:"mode"`
	Hostname  string  `json:"hostname"`
	Stdout    string  `json:"stdout"`
	Stderr    string  `json:"stderr"`
	ExitCode  int     `json:"exit_code"`
	ExecMs    float64 `json:"exec_ms"`
	Error     string  `json:"error"`
}

// Server implements the real Topology 2 async tool_executor plane.
type Server struct {
	atespace         string
	atenetURL        string
	statelessPoolURL string
	ateBridgeURL     string
	ateTokenFile     string
	estimator        *tracelab.Estimator
	maxBodyBytes     int64
	controlTimeout   time.Duration
	execTimeout      time.Duration
	atenetClient     *http.Client
	httpClient       *http.Client

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	inFlight        atomic.Int64
	peakQueueDepth  atomic.Int64
	statefulCount   atomic.Int64
	statelessCount  atomic.Int64
	suspendCount    atomic.Int64
	suspendErrCount atomic.Int64
	prewarmCount    atomic.Int64
	prewarmErrCount atomic.Int64
	callbackErrors  atomic.Int64

	stateMu       sync.Mutex
	sessionActors map[string]string
	prewarmedAt   map[string]time.Time
	actorStates   map[string]string
}

// NewServer validates cfg and constructs a Server.
func NewServer(cfg Config) (*Server, error) {
	atespace := strings.TrimSpace(cfg.Atespace)
	if atespace == "" {
		atespace = "topo2-agent"
	}
	if !validResourceNameRE.MatchString(atespace) {
		return nil, fmt.Errorf("tool-executor: invalid atespace %q", cfg.Atespace)
	}
	atenetURL := strings.TrimRight(strings.TrimSpace(cfg.AtenetURL), "/")
	if err := validateHTTPURL(atenetURL); err != nil {
		return nil, fmt.Errorf("tool-executor: atenet-url: %w", err)
	}
	statelessURL := strings.TrimRight(strings.TrimSpace(cfg.StatelessPoolURL), "/")
	if statelessURL != "" {
		if err := validateHTTPURL(statelessURL); err != nil {
			return nil, fmt.Errorf("tool-executor: stateless-pool-url: %w", err)
		}
	}
	bridgeURL := strings.TrimRight(strings.TrimSpace(cfg.ATEBridgeURL), "/")
	if bridgeURL != "" {
		if err := validateHTTPURL(bridgeURL); err != nil {
			return nil, fmt.Errorf("tool-executor: ate-bridge-url: %w", err)
		}
	}

	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultMaxBodyBytes
	}
	ctrlTimeout := cfg.ControlTimeout
	if ctrlTimeout <= 0 {
		ctrlTimeout = defaultControlTimeout
	}
	execTimeout := cfg.ExecTimeout
	if execTimeout <= 0 {
		execTimeout = defaultExecTimeout
	}
	est := cfg.Estimator
	if est == nil {
		est = tracelab.NewDefaultEstimator()
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: execTimeout + 15*time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     90 * time.Second,
			},
		}
	}

	atenetClient := cfg.AtenetClient
	if atenetClient == nil {
		var err error
		atenetClient, err = buildAtenetHTTPClient(atenetURL, cfg.RouterCertDir, execTimeout+15*time.Second)
		if err != nil {
			return nil, fmt.Errorf("tool-executor: configure atenet mTLS client: %w", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		atespace:         atespace,
		atenetURL:        atenetURL,
		statelessPoolURL: statelessURL,
		ateBridgeURL:     bridgeURL,
		ateTokenFile:     strings.TrimSpace(cfg.ATETokenFile),
		estimator:        est,
		maxBodyBytes:     maxBody,
		controlTimeout:   ctrlTimeout,
		execTimeout:      execTimeout,
		atenetClient:     atenetClient,
		httpClient:       httpClient,
		ctx:              ctx,
		cancel:           cancel,
		sessionActors:    make(map[string]string),
		prewarmedAt:      make(map[string]time.Time),
		actorStates:      make(map[string]string),
	}, nil
}

// Close cancels background work and waits for in-flight tool executions to drain.
func (s *Server) Close() {
	s.cancel()
	s.wg.Wait()
}

// ServeHTTP dispatches all tool-executor endpoints.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimSuffix(r.URL.Path, "/")
	switch {
	case (path == "/healthz" || path == "/readyz") && r.Method == http.MethodGet:
		s.handleHealthz(w)
	case path == "/v1/metrics" && r.Method == http.MethodGet:
		s.handleMetrics(w)
	case path == "/v1/signals" && r.Method == http.MethodGet:
		s.handleSignals(w)
	case path == "/v1/tools/execute" && r.Method == http.MethodPost:
		s.handleExecuteTool(w, r)
	case strings.HasPrefix(path, "/v1/actors/") && strings.HasSuffix(path, "/suspend") && r.Method == http.MethodPost:
		rawActor := extractMiddlePath(r.URL.EscapedPath(), "/v1/actors/", "/suspend")
		s.handleActorAction(w, r, rawActor, "suspend")
	case strings.HasPrefix(path, "/v1/actors/") && strings.HasSuffix(path, "/prewarm") && r.Method == http.MethodPost:
		rawActor := extractMiddlePath(r.URL.EscapedPath(), "/v1/actors/", "/prewarm")
		s.handleActorAction(w, r, rawActor, "prewarm")
	case strings.HasPrefix(path, "/v1/sessions/") && strings.HasSuffix(path, "/state") && r.Method == http.MethodPost:
		sid := extractMiddlePath(r.URL.EscapedPath(), "/v1/sessions/", "/state")
		s.handleSessionState(w, r, sid)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter) {
	sessions, rounds, tools := s.estimator.Stats()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                true,
		"service":           "tool-executor",
		"atespace":          s.atespace,
		"queue_depth":       s.inFlight.Load(),
		"peak_queue_depth":  s.peakQueueDepth.Load(),
		"tracelab_sessions": sessions,
		"tracelab_rounds":   rounds,
		"tracelab_tools":    tools,
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter) {
	writeJSON(w, http.StatusOK, map[string]any{
		"queue_depth":       s.inFlight.Load(),
		"peak_queue_depth":  s.peakQueueDepth.Load(),
		"tools_stateful":    s.statefulCount.Load(),
		"tools_stateless":   s.statelessCount.Load(),
		"actor_suspends":    s.suspendCount.Load(),
		"actor_suspend_err": s.suspendErrCount.Load(),
		"actor_prewarms":    s.prewarmCount.Load(),
		"actor_prewarm_err": s.prewarmErrCount.Load(),
		"callback_errors":   s.callbackErrors.Load(),
	})
}

func (s *Server) handleSignals(w http.ResponseWriter) {
	depth := int(s.inFlight.Load())
	peak := int(s.peakQueueDepth.Load())
	recommended := 2
	if depth > 4 {
		recommended = (depth + 1) / 2
	}
	writeJSON(w, http.StatusOK, AutoscalerSignals{
		ToolQueueDepth:          depth,
		PeakToolQueueDepth:      peak,
		RecommendedActorWorkers: recommended,
	})
}

func (s *Server) handleExecuteTool(w http.ResponseWriter, r *http.Request) {
	raw, err := readBoundedBody(r, s.maxBodyBytes)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var req ToolExecRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid JSON: %v", err)})
		return
	}
	req.RequestID = strings.TrimSpace(req.RequestID)
	req.SessionID = strings.TrimSpace(req.SessionID)
	if req.SessionID == "" {
		req.SessionID = firstHeader(r, headerSessionID, headerLegacySessionID)
	}
	req.ToolName = strings.TrimSpace(req.ToolName)
	req.CallbackURL = strings.TrimSpace(req.CallbackURL)
	if req.RequestID == "" || req.SessionID == "" || req.ToolName == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "request_id, session_id, and tool_name are required"})
		return
	}
	if err := validateHTTPURL(req.CallbackURL); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid callback_url: %v", err)})
		return
	}

	rawActor := strings.TrimSpace(req.ActorID)
	if rawActor == "" {
		rawActor = firstHeader(r, headerTargetActor, headerActorName)
	}
	var resolvedActor string
	if rawActor != "" {
		as, name, err := splitActorRef(rawActor, s.atespace)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		resolvedActor = as + "/" + name
		s.stateMu.Lock()
		s.sessionActors[req.SessionID] = resolvedActor
		s.stateMu.Unlock()
	}

	est := s.estimator.PredictTool(req.ToolName, int(s.inFlight.Load()))
	routeToActor := est.Stateful || s.statelessPoolURL == ""
	if routeToActor {
		est.RouteTarget = tracelab.RouteTargetSubstrateActor
	}
	if routeToActor && resolvedActor == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": fmt.Sprintf("tool %q requires actor_id or %s header", req.ToolName, headerTargetActor),
		})
		return
	}

	depth := s.inFlight.Add(1)
	updatePeak(&s.peakQueueDepth, depth)
	if est.Stateful {
		s.statefulCount.Add(1)
	} else {
		s.statelessCount.Add(1)
	}

	w.Header().Set(headerToolWaitEstimate, fmt.Sprintf("%.2f", est.EstimatedMs))
	w.Header().Set(headerToolQueueDepth, strconv.FormatInt(depth, 10))
	w.Header().Set(headerToolStateful, strconv.FormatBool(est.Stateful))
	w.Header().Set(headerToolRouteTarget, est.RouteTarget)
	writeJSON(w, http.StatusAccepted, map[string]any{
		"accepted":         true,
		"request_id":       req.RequestID,
		"session_id":       req.SessionID,
		"actor_id":         resolvedActor,
		"tool_name":        req.ToolName,
		"stateful":         est.Stateful,
		"route_target":     est.RouteTarget,
		"wait_estimate_ms": est.EstimatedMs,
		"queue_depth":      depth,
	})

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.inFlight.Add(-1)
		s.executeAsync(req, resolvedActor, est)
	}()
}

func (s *Server) executeAsync(req ToolExecRequest, resolvedActor string, est tracelab.ToolEstimate) {
	ctx, cancel := context.WithTimeout(s.ctx, s.execTimeout)
	defer cancel()

	result := ToolExecResult{
		RequestID:   req.RequestID,
		SessionID:   req.SessionID,
		ActorID:     resolvedActor,
		TurnIndex:   req.TurnIndex,
		ToolName:    req.ToolName,
		RouteTarget: est.RouteTarget,
		Stateful:    est.Stateful,
	}

	if est.Stateful || s.statelessPoolURL == "" {
		wasPrewarmed := s.consumePrewarmFlag(resolvedActor)
		result.WasPrewarmed = wasPrewarmed
		execResp, wakeWaitMs, totalMs, err := s.dispatchToActor(ctx, req, resolvedActor)
		result.WakeWaitMs = round2(wakeWaitMs)
		if err != nil {
			result.ExecDurationMs = round2(totalMs)
			result.ErrorMessage = err.Error()
		} else {
			if execResp.ExecMs > 0 {
				result.ExecDurationMs = round2(execResp.ExecMs)
			} else {
				result.ExecDurationMs = round2(totalMs)
			}
			result.Output = formatExecOutput(execResp)
			if execResp.Error != "" {
				result.ErrorMessage = execResp.Error
			} else if execResp.ExitCode != 0 {
				result.ErrorMessage = fmt.Sprintf("command exited with code %d", execResp.ExitCode)
			}
			s.stateMu.Lock()
			s.actorStates[resolvedActor] = "RUNNING"
			s.stateMu.Unlock()
		}
	} else {
		execResp, totalMs, err := s.dispatchToStatelessPool(ctx, req)
		if err != nil {
			result.ExecDurationMs = round2(totalMs)
			result.ErrorMessage = err.Error()
		} else {
			if execResp.ExecMs > 0 {
				result.ExecDurationMs = round2(execResp.ExecMs)
			} else {
				result.ExecDurationMs = round2(totalMs)
			}
			result.Output = formatExecOutput(execResp)
			if execResp.Error != "" {
				result.ErrorMessage = execResp.Error
			}
		}
	}

	if err := s.deliverCallback(ctx, req.CallbackURL, result); err != nil {
		s.callbackErrors.Add(1)
	}
}

func (s *Server) dispatchToActor(ctx context.Context, req ToolExecRequest, resolvedActor string) (actorExecResponse, float64, float64, error) {
	payloadBytes, err := json.Marshal(actorExecPayload{
		RequestID: req.RequestID,
		SessionID: req.SessionID,
		ToolName:  req.ToolName,
		ArgsJSON:  req.ArgsJSON,
		TimeoutMs: int(s.execTimeout / time.Millisecond),
	})
	if err != nil {
		return actorExecResponse{}, 0, 0, err
	}

	t0 := time.Now()
	backoff := 150 * time.Millisecond
	var lastErr error

	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return actorExecResponse{}, float64(time.Since(t0)) / float64(time.Millisecond), float64(time.Since(t0)) / float64(time.Millisecond), fmt.Errorf("actor %s exec timed out: %w (last=%v)", resolvedActor, ctx.Err(), lastErr)
		}

		reqStart := time.Now()
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, s.atenetURL+"/exec", bytes.NewReader(payloadBytes))
		if err != nil {
			return actorExecResponse{}, 0, 0, err
		}
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set(headerTargetActor, resolvedActor)
		httpReq.Header.Set(headerSessionID, req.SessionID)
		httpReq.Header.Set(headerLegacySessionID, req.SessionID)

		resp, err := s.atenetClient.Do(httpReq)
		if err != nil {
			lastErr = err
			if !sleepContext(ctx, backoff) {
				return actorExecResponse{}, float64(time.Since(t0)) / float64(time.Millisecond), float64(time.Since(t0)) / float64(time.Millisecond), fmt.Errorf("actor %s dial error: %w", resolvedActor, lastErr)
			}
			backoff = minDuration(backoff*2, 1500*time.Millisecond)
			continue
		}

		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, s.maxBodyBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			if !sleepContext(ctx, backoff) {
				return actorExecResponse{}, float64(time.Since(t0)) / float64(time.Millisecond), float64(time.Since(t0)) / float64(time.Millisecond), lastErr
			}
			backoff = minDuration(backoff*2, 1500*time.Millisecond)
			continue
		}

		// Agent Substrate atenet-router returns 502/503/504 while an actor is
		// waking from snapshot or waiting for a fixed-pool worker slot.
		if resp.StatusCode == http.StatusBadGateway ||
			resp.StatusCode == http.StatusServiceUnavailable ||
			resp.StatusCode == http.StatusGatewayTimeout {
			lastErr = fmt.Errorf("atenet HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
			if !sleepContext(ctx, backoff) {
				return actorExecResponse{}, float64(time.Since(t0)) / float64(time.Millisecond), float64(time.Since(t0)) / float64(time.Millisecond), lastErr
			}
			backoff = minDuration(backoff*2, 1500*time.Millisecond)
			continue
		}

		totalMs := float64(time.Since(t0)) / float64(time.Millisecond)
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return actorExecResponse{}, 0, totalMs, fmt.Errorf("actor %s HTTP %d: %s", resolvedActor, resp.StatusCode, strings.TrimSpace(string(raw)))
		}

		var out actorExecResponse
		if err := json.Unmarshal(raw, &out); err != nil {
			return actorExecResponse{}, 0, totalMs, fmt.Errorf("decode actor response: %w", err)
		}
		// Wake wait is time spent before the winning request + any resume stall
		// inside atenet-router beyond the actor's measured exec_ms.
		attemptTotalMs := float64(time.Since(reqStart)) / float64(time.Millisecond)
		retryOverheadMs := float64(reqStart.Sub(t0)) / float64(time.Millisecond)
		inCallWakeMs := math.Max(0, attemptTotalMs-out.ExecMs)
		wakeWaitMs := retryOverheadMs + inCallWakeMs
		return out, wakeWaitMs, totalMs, nil
	}
}

func (s *Server) dispatchToStatelessPool(ctx context.Context, req ToolExecRequest) (actorExecResponse, float64, error) {
	payloadBytes, err := json.Marshal(actorExecPayload{
		RequestID: req.RequestID,
		SessionID: req.SessionID,
		ToolName:  req.ToolName,
		ArgsJSON:  req.ArgsJSON,
		TimeoutMs: int(s.execTimeout / time.Millisecond),
	})
	if err != nil {
		return actorExecResponse{}, 0, err
	}
	t0 := time.Now()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, s.statelessPoolURL+"/exec", bytes.NewReader(payloadBytes))
	if err != nil {
		return actorExecResponse{}, 0, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set(headerSessionID, req.SessionID)

	resp, err := s.httpClient.Do(httpReq)
	totalMs := float64(time.Since(t0)) / float64(time.Millisecond)
	if err != nil {
		return actorExecResponse{}, totalMs, fmt.Errorf("stateless pool request failed: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, s.maxBodyBytes))
	if err != nil {
		return actorExecResponse{}, totalMs, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return actorExecResponse{}, totalMs, fmt.Errorf("stateless pool HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out actorExecResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return actorExecResponse{}, totalMs, fmt.Errorf("decode stateless response: %w", err)
	}
	return out, totalMs, nil
}

func (s *Server) deliverCallback(ctx context.Context, callbackURL string, res ToolExecResult) error {
	raw, err := json.Marshal(res)
	if err != nil {
		return err
	}
	backoff := 100 * time.Millisecond
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		cbCtx, cancel := context.WithTimeout(ctx, s.controlTimeout)
		req, err := http.NewRequestWithContext(cbCtx, http.MethodPost, callbackURL, bytes.NewReader(raw))
		if err != nil {
			cancel()
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := s.httpClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
			_ = resp.Body.Close()
			cancel()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return nil
			}
			lastErr = fmt.Errorf("callback %s HTTP %d", callbackURL, resp.StatusCode)
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				return lastErr
			}
		} else {
			cancel()
			lastErr = err
		}
		if !sleepContext(ctx, backoff) {
			return lastErr
		}
		backoff *= 2
	}
	return lastErr
}

func (s *Server) handleActorAction(w http.ResponseWriter, r *http.Request, rawActor, action string) {
	as, name, err := splitActorRef(rawActor, s.atespace)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	raw, err := readBoundedBody(r, s.maxBodyBytes)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var req ActorActionRequest
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid JSON: %v", err)})
			return
		}
	}

	var bridgeAction string
	if action == "suspend" {
		bridgeAction = "suspend"
	} else {
		bridgeAction = "resume"
	}

	ctrlCtx, cancel := context.WithTimeout(r.Context(), s.controlTimeout)
	defer cancel()

	statusCode, bridgeErr := s.callATEBridge(ctrlCtx, as, name, bridgeAction, req)
	actorKey := as + "/" + name
	if bridgeErr != nil {
		if action == "suspend" {
			s.suspendErrCount.Add(1)
		} else {
			s.prewarmErrCount.Add(1)
		}
		errLower := strings.ToLower(bridgeErr.Error())
		switch {
		case statusCode == http.StatusNotFound || strings.Contains(errLower, "notfound") || strings.Contains(errLower, "not found"):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": bridgeErr.Error()})
			return
		case statusCode == http.StatusServiceUnavailable:
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": bridgeErr.Error()})
			return
		case statusCode == http.StatusTooManyRequests || strings.Contains(errLower, "resourceexhausted") || strings.Contains(errLower, "no worker has room"):
			// Return 429 (not 5xx) on fixed-pool slot saturation so upstream
			// advisory circuit breakers do not trip and disable actor suspends.
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": bridgeErr.Error()})
			return
		default:
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": bridgeErr.Error()})
			return
		}
	}

	s.stateMu.Lock()
	if action == "suspend" {
		s.suspendCount.Add(1)
		s.actorStates[actorKey] = "SUSPENDED"
		delete(s.prewarmedAt, actorKey)
	} else {
		s.prewarmCount.Add(1)
		s.actorStates[actorKey] = "RUNNING"
		s.prewarmedAt[actorKey] = time.Now()
	}
	s.stateMu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"action":   action,
		"actor_id": actorKey,
	})
}

func (s *Server) handleSessionState(w http.ResponseWriter, r *http.Request, sessionID string) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "session_id is required"})
		return
	}
	raw, err := readBoundedBody(r, s.maxBodyBytes)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var req SessionStateRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid JSON: %v", err)})
		return
	}

	actorKey := strings.TrimSpace(req.ActorID)
	if actorKey == "" {
		actorKey = firstHeader(r, headerTargetActor, headerActorName)
	}
	if actorKey != "" {
		as, name, err := splitActorRef(actorKey, s.atespace)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		actorKey = as + "/" + name
		s.stateMu.Lock()
		s.sessionActors[sid] = actorKey
		s.stateMu.Unlock()
	} else {
		s.stateMu.Lock()
		actorKey = s.sessionActors[sid]
		s.stateMu.Unlock()
	}

	switch strings.ToLower(strings.TrimSpace(req.State)) {
	case "open":
		if actorKey != "" {
			if as, name, err := splitActorRef(actorKey, s.atespace); err == nil {
				ctrlCtx, cancel := context.WithTimeout(r.Context(), s.controlTimeout)
				defer cancel()
				if _, err := s.callATEBridge(ctrlCtx, as, name, "resume", ActorActionRequest{
					SessionID: sid,
					Reason:    "session_open",
					TurnIndex: req.TurnIndex,
				}); err == nil {
					s.prewarmCount.Add(1)
				}
			}
		}
	case "idle", "archive":
		if actorKey != "" {
			if as, name, err := splitActorRef(actorKey, s.atespace); err == nil {
				ctrlCtx, cancel := context.WithTimeout(r.Context(), s.controlTimeout)
				defer cancel()
				if _, err := s.callATEBridge(ctrlCtx, as, name, "suspend", ActorActionRequest{
					SessionID: sid,
					Reason:    "session_" + req.State,
					TurnIndex: req.TurnIndex,
				}); err == nil {
					s.suspendCount.Add(1)
				}
			}
		}
	case "delete":
		s.stateMu.Lock()
		delete(s.sessionActors, sid)
		if actorKey != "" {
			delete(s.prewarmedAt, actorKey)
			delete(s.actorStates, actorKey)
		}
		s.stateMu.Unlock()
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid session state %q", req.State)})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"session_id": sid,
		"state":      req.State,
		"actor_id":   actorKey,
	})
}

func (s *Server) callATEBridge(ctx context.Context, atespace, actor, action string, req ActorActionRequest) (int, error) {
	if s.ateBridgeURL == "" {
		return http.StatusServiceUnavailable, errors.New("ateapi-http-bridge is not configured (set --ate-bridge-url)")
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return 0, err
	}
	target := fmt.Sprintf("%s/v1/atespaces/%s/actors/%s/%s",
		s.ateBridgeURL, url.PathEscape(atespace), url.PathEscape(actor), action)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("x-atespace", atespace)
	if s.ateTokenFile != "" {
		rawTok, err := os.ReadFile(s.ateTokenFile)
		if err != nil {
			return 0, fmt.Errorf("read ATE token file %q: %w", s.ateTokenFile, err)
		}
		tok := strings.TrimSpace(string(rawTok))
		if tok == "" {
			return 0, fmt.Errorf("ATE token file %q is empty", s.ateTokenFile)
		}
		httpReq.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := s.httpClient.Do(httpReq)
	if err != nil {
		return 0, fmt.Errorf("ateapi-http-bridge %s failed: %w", action, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp.StatusCode, nil
	}
	return resp.StatusCode, fmt.Errorf("ateapi-http-bridge %s %s/%s returned HTTP %d: %s",
		action, atespace, actor, resp.StatusCode, strings.TrimSpace(string(body)))
}

func (s *Server) consumePrewarmFlag(actorKey string) bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	ts, ok := s.prewarmedAt[actorKey]
	if !ok {
		return false
	}
	delete(s.prewarmedAt, actorKey)
	return time.Since(ts) < 5*time.Minute
}

func buildAtenetHTTPClient(atenetURL, certDir string, timeout time.Duration) (*http.Client, error) {
	tr := &http.Transport{
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
	}
	if strings.HasPrefix(strings.ToLower(atenetURL), "https://") && strings.TrimSpace(certDir) != "" {
		caPath := filepath.Join(certDir, "router-ca.pem")
		bundlePath := filepath.Join(certDir, "credential-bundle.pem")
		caPEM, err := os.ReadFile(caPath)
		if err != nil {
			return nil, fmt.Errorf("read router CA %q: %w", caPath, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("parse router CA %q: no valid certificates", caPath)
		}
		if _, err := tls.LoadX509KeyPair(bundlePath, bundlePath); err != nil {
			return nil, fmt.Errorf("load SPIFFE client bundle %q: %w", bundlePath, err)
		}
		tr.TLSClientConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    pool,
			// Reload dynamically on every TLS handshake so rotated podCertificates
			// never cause expired-cert failures in long-running pods.
			GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				cert, err := tls.LoadX509KeyPair(bundlePath, bundlePath)
				if err != nil {
					return nil, err
				}
				return &cert, nil
			},
		}
	}
	return &http.Client{Timeout: timeout, Transport: tr}, nil
}

func splitActorRef(raw, defaultAtespace string) (string, string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", errors.New("actor_id must not be empty")
	}
	if unescaped, err := url.PathUnescape(trimmed); err == nil {
		trimmed = strings.TrimSpace(unescaped)
	}
	if as, name, ok := strings.Cut(trimmed, "/"); ok {
		if strings.Contains(name, "/") || !validResourceNameRE.MatchString(as) || !validResourceNameRE.MatchString(name) {
			return "", "", fmt.Errorf("invalid actor_id %q", raw)
		}
		return as, name, nil
	}
	if !validResourceNameRE.MatchString(trimmed) {
		return "", "", fmt.Errorf("invalid actor_id %q", raw)
	}
	return defaultAtespace, trimmed, nil
}

func extractMiddlePath(escapedPath, prefix, suffix string) string {
	trimmed := strings.TrimSuffix(escapedPath, "/")
	mid := strings.TrimPrefix(trimmed, prefix)
	mid = strings.TrimSuffix(mid, suffix)
	if unescaped, err := url.PathUnescape(mid); err == nil {
		return strings.TrimSpace(unescaped)
	}
	return strings.TrimSpace(mid)
}

func formatExecOutput(resp actorExecResponse) string {
	if resp.Stderr == "" {
		return resp.Stdout
	}
	if resp.Stdout == "" {
		return resp.Stderr
	}
	return resp.Stdout + "\n[stderr]\n" + resp.Stderr
}

func validateHTTPURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("URL must not be empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return fmt.Errorf("invalid http(s) URL %q", raw)
	}
	return nil
}

func readBoundedBody(r *http.Request, maxBytes int64) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	_ = r.Body.Close()
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}
	if int64(len(raw)) > maxBytes {
		return nil, errors.New("request body exceeds limit")
	}
	return raw, nil
}

func firstHeader(r *http.Request, names ...string) string {
	for _, n := range names {
		if v := strings.TrimSpace(r.Header.Get(n)); v != "" {
			return v
		}
	}
	return ""
}

func updatePeak(peak *atomic.Int64, val int64) {
	for {
		cur := peak.Load()
		if val <= cur {
			return
		}
		if peak.CompareAndSwap(cur, val) {
			return
		}
	}
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
