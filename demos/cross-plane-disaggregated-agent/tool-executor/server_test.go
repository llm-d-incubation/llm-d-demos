// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/llm-d-incubation/llm-d-demos/shared/go/tracelab"
)

func TestToolExecutorStatefulAndStatelessDispatchAndLifecycle(t *testing.T) {
	var (
		actorCalls     atomic.Int32
		statelessCalls atomic.Int32
		bridgeMu       sync.Mutex
		bridgePaths    []string
		bridgeAuth     string
	)

	// Fake atenet-router forwarding to real exec-actor payload shape; simulate
	// one transient 503 waking response before 200 OK.
	atenetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/exec" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get(headerTargetActor) != "topo2-agent/actor-01" {
			http.Error(w, "bad target actor", http.StatusBadRequest)
			return
		}
		if actorCalls.Add(1) == 1 {
			http.Error(w, "actor waking", http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, actorExecResponse{
			RequestID: "req-bash",
			ToolName:  "Bash",
			Mode:      "actor",
			Hostname:  "gvisor-actor-01",
			Stdout:    "pytest passed: 12/12",
			ExitCode:  0,
			ExecMs:    42.5,
		})
	}))
	defer atenetSrv.Close()

	// Stateless pod pool server.
	statelessSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/exec" {
			http.NotFound(w, r)
			return
		}
		statelessCalls.Add(1)
		writeJSON(w, http.StatusOK, actorExecResponse{
			RequestID: "req-search",
			ToolName:  "WebSearch",
			Mode:      "stateless",
			Hostname:  "topo2-stateless-pool-0",
			Stdout:    `{"results":["match-1"]}`,
			ExitCode:  0,
			ExecMs:    11.2,
		})
	}))
	defer statelessSrv.Close()

	// ateapi-http-bridge server.
	bridgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bridgeMu.Lock()
		bridgePaths = append(bridgePaths, r.URL.Path)
		bridgeAuth = r.Header.Get("Authorization")
		bridgeMu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	}))
	defer bridgeSrv.Close()

	// Callback receiver.
	cbCh := make(chan ToolExecResult, 4)
	cbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var res ToolExecResult
		if err := json.NewDecoder(r.Body).Decode(&res); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		cbCh <- res
		w.WriteHeader(http.StatusOK)
	}))
	defer cbSrv.Close()

	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("test-ate-jwt\n"), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}

	srv, err := NewServer(Config{
		Atespace:         "topo2-agent",
		AtenetURL:        atenetSrv.URL,
		StatelessPoolURL: statelessSrv.URL,
		ATEBridgeURL:     bridgeSrv.URL,
		ATETokenFile:     tokFile,
		ControlTimeout:   5 * time.Second,
		ExecTimeout:      10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	// 1. Suspend + Prewarm actor via escaped actor ID (url.PathEscape).
	escapedActor := url.PathEscape("topo2-agent/actor-01")
	recSusp := httptest.NewRecorder()
	srv.ServeHTTP(recSusp, httptest.NewRequest(http.MethodPost, "/v1/actors/"+escapedActor+"/suspend", bytes.NewBufferString(`{"session_id":"sess-1","reason":"o1"}`)))
	if recSusp.Code != http.StatusOK {
		t.Fatalf("suspend status = %d, body = %s", recSusp.Code, recSusp.Body.String())
	}

	recPre := httptest.NewRecorder()
	srv.ServeHTTP(recPre, httptest.NewRequest(http.MethodPost, "/v1/actors/"+escapedActor+"/prewarm", bytes.NewBufferString(`{"session_id":"sess-1","tool_name":"Bash"}`)))
	if recPre.Code != http.StatusOK {
		t.Fatalf("prewarm status = %d, body = %s", recPre.Code, recPre.Body.String())
	}

	bridgeMu.Lock()
	if len(bridgePaths) != 2 ||
		bridgePaths[0] != "/v1/atespaces/topo2-agent/actors/actor-01/suspend" ||
		bridgePaths[1] != "/v1/atespaces/topo2-agent/actors/actor-01/resume" {
		t.Fatalf("unexpected bridge paths: %v", bridgePaths)
	}
	if bridgeAuth != "Bearer test-ate-jwt" {
		t.Fatalf("unexpected bridge auth header: %q", bridgeAuth)
	}
	bridgeMu.Unlock()

	// 2. Stateful tool (Bash) -> 202 + substrate-actor + async callback with was_prewarmed=true.
	bashReq, _ := json.Marshal(ToolExecRequest{
		RequestID:   "req-bash",
		SessionID:   "sess-1",
		ActorID:     "topo2-agent/actor-01",
		TurnIndex:   1,
		ToolName:    "Bash",
		ArgsJSON:    `{"command":"pytest"}`,
		CallbackURL: cbSrv.URL + "/v1/callbacks/tool",
	})
	recBash := httptest.NewRecorder()
	srv.ServeHTTP(recBash, httptest.NewRequest(http.MethodPost, "/v1/tools/execute", bytes.NewReader(bashReq)))
	if recBash.Code != http.StatusAccepted {
		t.Fatalf("Bash status = %d, body = %s", recBash.Code, recBash.Body.String())
	}
	if recBash.Header().Get(headerToolStateful) != "true" ||
		recBash.Header().Get(headerToolRouteTarget) != "substrate-actor" ||
		recBash.Header().Get(headerToolWaitEstimate) == "" {
		t.Fatalf("missing/wrong 202 headers for Bash: %v", recBash.Header())
	}

	select {
	case res := <-cbCh:
		if !res.Stateful || res.RouteTarget != "substrate-actor" || !res.WasPrewarmed || !strings.Contains(res.Output, "pytest passed") {
			t.Fatalf("unexpected Bash callback result: %+v", res)
		}
		if res.WakeWaitMs <= 0 {
			t.Fatalf("expected positive WakeWaitMs after 503 retry, got %v", res.WakeWaitMs)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Bash callback")
	}

	// 3. Stateless tool (WebSearch) -> 202 + stateless-pod-pool without touching atenet-router.
	beforeActorCalls := actorCalls.Load()
	searchReq, _ := json.Marshal(ToolExecRequest{
		RequestID:   "req-search",
		SessionID:   "sess-1",
		ActorID:     "topo2-agent/actor-01",
		TurnIndex:   2,
		ToolName:    "WebSearch",
		ArgsJSON:    `{"query":"vllm kv offload"}`,
		CallbackURL: cbSrv.URL + "/v1/callbacks/tool",
	})
	recSearch := httptest.NewRecorder()
	srv.ServeHTTP(recSearch, httptest.NewRequest(http.MethodPost, "/v1/tools/execute", bytes.NewReader(searchReq)))
	if recSearch.Code != http.StatusAccepted {
		t.Fatalf("WebSearch status = %d, body = %s", recSearch.Code, recSearch.Body.String())
	}
	if recSearch.Header().Get(headerToolStateful) != "false" ||
		recSearch.Header().Get(headerToolRouteTarget) != "stateless-pod-pool" {
		t.Fatalf("wrong headers for WebSearch: %v", recSearch.Header())
	}

	select {
	case res := <-cbCh:
		if res.Stateful || res.RouteTarget != "stateless-pod-pool" || !strings.Contains(res.Output, "match-1") {
			t.Fatalf("unexpected WebSearch callback result: %+v", res)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for WebSearch callback")
	}
	if actorCalls.Load() != beforeActorCalls || statelessCalls.Load() != 1 {
		t.Fatalf("stateless tool should bypass actor: actorCalls=%d statelessCalls=%d", actorCalls.Load(), statelessCalls.Load())
	}

	// 4. Signals & healthz.
	recSig := httptest.NewRecorder()
	srv.ServeHTTP(recSig, httptest.NewRequest(http.MethodGet, "/v1/signals", nil))
	if recSig.Code != http.StatusOK {
		t.Fatalf("signals status = %d", recSig.Code)
	}
	var sig AutoscalerSignals
	if err := json.Unmarshal(recSig.Body.Bytes(), &sig); err != nil {
		t.Fatalf("decode signals: %v", err)
	}
	if sig.PeakToolQueueDepth < 1 {
		t.Fatalf("expected peak queue depth >= 1, got %+v", sig)
	}
}

func TestActorActionMapsResourceExhaustedTo429AndNotFoundTo404(t *testing.T) {
	bridgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/resume") {
			http.Error(w, `rpc error: code = ResourceExhausted desc = no worker has room for the actor`, http.StatusInternalServerError)
			return
		}
		http.Error(w, `rpc error: code = NotFound desc = Actor not found`, http.StatusInternalServerError)
	}))
	defer bridgeSrv.Close()

	srv, err := NewServer(Config{
		Atespace:         "topo2-agent",
		AtenetURL:        bridgeSrv.URL,
		StatelessPoolURL: bridgeSrv.URL,
		ATEBridgeURL:     bridgeSrv.URL,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	escaped := url.PathEscape("topo2-agent/actor-full")
	recPre := httptest.NewRecorder()
	srv.ServeHTTP(recPre, httptest.NewRequest(http.MethodPost, "/v1/actors/"+escaped+"/prewarm", bytes.NewBufferString(`{"session_id":"s1"}`)))
	if recPre.Code != http.StatusTooManyRequests {
		t.Fatalf("ResourceExhausted prewarm status = %d, want 429 (%s)", recPre.Code, recPre.Body.String())
	}

	recSusp := httptest.NewRecorder()
	srv.ServeHTTP(recSusp, httptest.NewRequest(http.MethodPost, "/v1/actors/"+escaped+"/suspend", bytes.NewBufferString(`{"session_id":"s1"}`)))
	if recSusp.Code != http.StatusNotFound {
		t.Fatalf("NotFound suspend status = %d, want 404 (%s)", recSusp.Code, recSusp.Body.String())
	}
}

func TestToolExecutorEmptyStatelessPoolRoutesToActor(t *testing.T) {
	var actorCalls atomic.Int32
	atenetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		actorCalls.Add(1)
		writeJSON(w, http.StatusOK, actorExecResponse{
			RequestID: "req-ws",
			ToolName:  "WebSearch",
			Mode:      "actor",
			Hostname:  "gvisor-actor-01",
			Stdout:    "in-actor-search-ok",
			ExitCode:  0,
			ExecMs:    5.1,
		})
	}))
	defer atenetSrv.Close()

	cbCh := make(chan ToolExecResult, 1)
	cbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var res ToolExecResult
		if err := json.NewDecoder(r.Body).Decode(&res); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		cbCh <- res
		w.WriteHeader(http.StatusOK)
	}))
	defer cbSrv.Close()

	srv, err := NewServer(Config{
		Atespace:  "topo2-agent",
		AtenetURL: atenetSrv.URL,
	})
	if err != nil {
		t.Fatalf("NewServer with empty StatelessPoolURL and ATEBridgeURL: %v", err)
	}
	defer srv.Close()

	// Suspend fails hard with 503 when ATEBridgeURL is not configured.
	suspRec := httptest.NewRecorder()
	srv.ServeHTTP(suspRec, httptest.NewRequest(http.MethodPost, "/v1/actors/"+url.PathEscape("topo2-agent/actor-01")+"/suspend", bytes.NewBufferString(`{"session_id":"sess-ws"}`)))
	if suspRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("suspend without bridge status = %d, want 503", suspRec.Code)
	}

	reqBody, _ := json.Marshal(ToolExecRequest{
		RequestID:   "req-ws",
		SessionID:   "sess-ws",
		ActorID:     "topo2-agent/actor-01",
		TurnIndex:   1,
		ToolName:    "WebSearch",
		ArgsJSON:    `{"query":"llm-d"}`,
		CallbackURL: cbSrv.URL + "/v1/callbacks/tool",
	})
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/tools/execute", bytes.NewReader(reqBody)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(headerToolRouteTarget) != tracelab.RouteTargetSubstrateActor {
		t.Fatalf("route_target = %q, want %q", rec.Header().Get(headerToolRouteTarget), tracelab.RouteTargetSubstrateActor)
	}
	select {
	case res := <-cbCh:
		if res.RouteTarget != tracelab.RouteTargetSubstrateActor || !strings.Contains(res.Output, "in-actor-search-ok") {
			t.Fatalf("unexpected callback result: %+v", res)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for callback")
	}
	if actorCalls.Load() != 1 {
		t.Fatalf("actorCalls = %d, want 1", actorCalls.Load())
	}
}
