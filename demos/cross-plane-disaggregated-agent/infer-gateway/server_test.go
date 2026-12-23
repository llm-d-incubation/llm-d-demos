// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestInferGatewayDirectStreamFrame1AndKVPrefetch(t *testing.T) {
	var (
		prewarmCalls atomic.Int32
		seenGated    atomic.Bool
	)

	// Fake vLLM / agent-substrate-epp SSE endpoint.
	vllmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if r.Header.Get(headerCPOKVPrefetch) == "true" {
			prewarmCalls.Add(1)
			writeJSON(w, http.StatusOK, map[string]any{
				"id": "prewarm-1",
				"choices": []map[string]any{
					{"index": 0, "message": map[string]any{"role": "assistant", "content": "."}, "finish_reason": "length"},
				},
			})
			return
		}
		if _, hasGate := body["kv_transfer_params"]; hasGate {
			seenGated.Store(true)
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)

		chunks := []string{
			`{"id":"cmpl-1","model":"Qwen/Qwen3-32B","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"Bash","arguments":""}}]}}]}`,
			`{"id":"cmpl-1","model":"Qwen/Qwen3-32B","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"command\":\"pytest -q\"}"}}]}}]}`,
			`{"id":"cmpl-1","model":"Qwen/Qwen3-32B","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":2048,"completion_tokens":24}}`,
		}
		for _, c := range chunks {
			fmt.Fprintf(w, "data: %s\n\n", c)
			flusher.Flush()
			time.Sleep(15 * time.Millisecond)
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer vllmSrv.Close()

	f1Ch := make(chan Frame1Notification, 2)
	cbCh := make(chan ResultMessage, 2)
	cbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/frame1":
			var n Frame1Notification
			if err := json.NewDecoder(r.Body).Decode(&n); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f1Ch <- n
			w.WriteHeader(http.StatusOK)
		case "/infer":
			var res ResultMessage
			if err := json.NewDecoder(r.Body).Decode(&res); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			cbCh <- res
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer cbSrv.Close()

	srv, err := NewServer(Config{
		DirectStreamURL:  vllmSrv.URL,
		DefaultModel:     "Qwen/Qwen3-32B",
		KVOffloadEnabled: false, // verify gating injects kv_transfer_params
		RequestTimeout:   10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	reqBody, _ := json.Marshal(AsyncInferRequest{
		RequestID:         "req-stream-1",
		SessionID:         "sess-stream-1",
		TurnIndex:         1,
		Model:             "Qwen/Qwen3-32B",
		InputTokensTotal:  4096,
		EstOutputTokens:   120,
		CallbackURL:       cbSrv.URL + "/infer",
		Frame1CallbackURL: cbSrv.URL + "/frame1",
		Payload:           json.RawMessage(`{"model":"Qwen/Qwen3-32B","messages":[{"role":"user","content":"run pytest"}]}`),
	})
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/inference/background", bytes.NewReader(reqBody)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(headerLLMWaitEstimate) == "" || rec.Header().Get(headerLLMQueueDepth) == "" {
		t.Fatalf("missing wait/queue headers: %v", rec.Header())
	}

	// Verify real Frame-1 notification arrives promptly with Stateful=true.
	select {
	case n := <-f1Ch:
		if n.ToolName != "Bash" || !n.Stateful || n.SessionID != "sess-stream-1" {
			t.Fatalf("unexpected Frame-1 notification: %+v", n)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Frame-1 notification")
	}

	// Verify completion callback arrives as ResultMessage JSON.
	select {
	case res := <-cbCh:
		if res.ID != "req-stream-1" || res.StatusCode != 200 || !strings.Contains(res.Payload, "pytest -q") {
			t.Fatalf("unexpected completion ResultMessage: %+v", res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for infer completion callback")
	}

	if !seenGated.Load() {
		t.Fatal("expected kv_transfer_params gating when kv_offload_enabled=false")
	}

	// Toggle KV offload on via /v1alpha/config, then invoke archive + prefetch.
	cfgRec := httptest.NewRecorder()
	srv.ServeHTTP(cfgRec, httptest.NewRequest(http.MethodPost, "/v1alpha/config", bytes.NewBufferString(`{"kv_offload_enabled":true}`)))
	if cfgRec.Code != http.StatusOK {
		t.Fatalf("POST /v1alpha/config status = %d", cfgRec.Code)
	}

	archRec := httptest.NewRecorder()
	srv.ServeHTTP(archRec, httptest.NewRequest(http.MethodPost, "/v1alpha/sessions/sess-stream-1/archive", bytes.NewBufferString(`{"target_tier":"DRAM"}`)))
	if archRec.Code != http.StatusOK {
		t.Fatalf("archive status = %d", archRec.Code)
	}

	preRec := httptest.NewRecorder()
	srv.ServeHTTP(preRec, httptest.NewRequest(http.MethodPost, "/v1alpha/sessions/sess-stream-1/prefetch", bytes.NewBufferString(`{"sourceTier":"L2_DRAM"}`)))
	if preRec.Code != http.StatusOK {
		t.Fatalf("prefetch status = %d, body = %s", preRec.Code, preRec.Body.String())
	}
	if prewarmCalls.Load() != 1 {
		t.Fatalf("expected 1 real vLLM prefetch call, got %d", prewarmCalls.Load())
	}
}

func TestInferGatewayRejectsUnsupportedDispatchModeAndMissingURL(t *testing.T) {
	if _, err := NewServer(Config{}); err == nil {
		t.Fatal("expected NewServer to fail when DirectStreamURL is empty")
	}

	vllmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer vllmSrv.Close()

	srv, err := NewServer(Config{
		DirectStreamURL: vllmSrv.URL,
		DefaultModel:    "Qwen/Qwen3-32B",
		RequestTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	reqBody, _ := json.Marshal(AsyncInferRequest{
		RequestID:   "req-bad-mode",
		SessionID:   "sess-bad-mode",
		Model:       "Qwen/Qwen3-32B",
		CallbackURL: "http://127.0.0.1:18080/infer",
		Metadata:    map[string]string{"dispatch_mode": "unsupported"},
		Payload:     json.RawMessage(`{"model":"Qwen/Qwen3-32B","messages":[{"role":"user","content":"ping"}]}`),
	})
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/inference/background", bytes.NewReader(reqBody)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for unsupported dispatch_mode, got %d: %s", rec.Code, rec.Body.String())
	}

	syncReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"Qwen/Qwen3-32B","messages":[{"role":"user","content":"ping"}]}`))
	syncReq.Header.Set("X-Dispatch-Mode", "unsupported")
	syncRec := httptest.NewRecorder()
	srv.ServeHTTP(syncRec, syncReq)
	if syncRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unsupported X-Dispatch-Mode, got %d: %s", syncRec.Code, syncRec.Body.String())
	}
}

func TestInferGatewaySyncChatCompletionsAndModels(t *testing.T) {
	vllmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if stream, _ := body["stream"].(bool); stream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			fmt.Fprint(w, "data: {\"id\":\"cmpl-s\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n")
			flusher.Flush()
			fmt.Fprint(w, "data: [DONE]\n\n")
			flusher.Flush()
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id":    "cmpl-sync-1",
			"model": "Qwen/Qwen3-32B",
			"choices": []map[string]any{
				{"index": 0, "message": map[string]any{"role": "assistant", "content": "direct sync ok"}, "finish_reason": "stop"},
			},
		})
	}))
	defer vllmSrv.Close()

	srv, err := NewServer(Config{
		DirectStreamURL: vllmSrv.URL,
		DefaultModel:    "Qwen/Qwen3-32B",
		RequestTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	// 1. GET /v1/models
	mRec := httptest.NewRecorder()
	srv.ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if mRec.Code != http.StatusOK || !strings.Contains(mRec.Body.String(), "Qwen/Qwen3-32B") {
		t.Fatalf("unexpected /v1/models response %d: %s", mRec.Code, mRec.Body.String())
	}

	// 2. Non-streaming POST /v1/chat/completions
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"Qwen/Qwen3-32B","messages":[{"role":"user","content":"ping"}]}`))
	req.Header.Set(headerSessionID, "sess-sync-1")
	cRec := httptest.NewRecorder()
	srv.ServeHTTP(cRec, req)
	if cRec.Code != http.StatusOK || !strings.Contains(cRec.Body.String(), "direct sync ok") {
		t.Fatalf("unexpected sync chat response %d: %s", cRec.Code, cRec.Body.String())
	}
	if cRec.Header().Get(headerLLMWaitEstimate) == "" {
		t.Fatalf("missing %s header", headerLLMWaitEstimate)
	}

	// 3. Streaming POST /v1/chat/completions
	sReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"Qwen/Qwen3-32B","stream":true,"messages":[{"role":"user","content":"ping"}]}`))
	sRec := httptest.NewRecorder()
	srv.ServeHTTP(sRec, sReq)
	if sRec.Code != http.StatusOK || !strings.Contains(sRec.Body.String(), "data: [DONE]") {
		t.Fatalf("unexpected streaming chat response %d: %s", sRec.Code, sRec.Body.String())
	}
}

func TestInferGatewayForwardsAuthHeadersToUpstream(t *testing.T) {
	type captured struct {
		path      string
		auth      string
		apiKey    string
		sessionID string
		prefetch  string
	}
	seenCh := make(chan captured, 8)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenCh <- captured{
			path:      r.URL.Path,
			auth:      r.Header.Get(headerAuthorization),
			apiKey:    r.Header.Get(headerAPIKey),
			sessionID: r.Header.Get(headerLegacySessionID),
			prefetch:  r.Header.Get(headerCPOKVPrefetch),
		}
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if stream, _ := body["stream"].(bool); stream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			fmt.Fprint(w, "data: {\"id\":\"cmpl-auth\",\"model\":\"Qwen/Qwen3-32B\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"auth-ok\"},\"finish_reason\":\"stop\"}]}\n\n")
			flusher.Flush()
			fmt.Fprint(w, "data: [DONE]\n\n")
			flusher.Flush()
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id":    "cmpl-auth-sync",
			"model": "Qwen/Qwen3-32B",
			"choices": []map[string]any{
				{"index": 0, "message": map[string]any{"role": "assistant", "content": "auth-sync-ok"}, "finish_reason": "stop"},
			},
		})
	}))
	defer upstream.Close()

	cbCh := make(chan ResultMessage, 2)
	cbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var res ResultMessage
		if err := json.NewDecoder(r.Body).Decode(&res); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		cbCh <- res
		w.WriteHeader(http.StatusOK)
	}))
	defer cbSrv.Close()

	// Pass upstream.URL + "/v1" to also verify trailing /v1 normalization avoids /v1/v1.
	srv, err := NewServer(Config{
		DirectStreamURL: upstream.URL + "/v1",
		UpstreamAPIKey:  "default-gw-token",
		DefaultModel:    "Qwen/Qwen3-32B",
		RequestTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.Close()

	// 1. Sync /v1/chat/completions forwards explicit Authorization + apikey + X-Session-Id.
	syncReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"Qwen/Qwen3-32B","messages":[{"role":"user","content":"hi"}]}`))
	syncReq.Header.Set(headerLegacySessionID, "sess-auth-1")
	syncReq.Header.Set(headerAuthorization, "Bearer tenant-bearer-key")
	syncReq.Header.Set(headerAPIKey, "kong-direct-key")
	syncRec := httptest.NewRecorder()
	srv.ServeHTTP(syncRec, syncReq)
	if syncRec.Code != http.StatusOK {
		t.Fatalf("sync chat status = %d, body = %s", syncRec.Code, syncRec.Body.String())
	}
	got := <-seenCh
	if got.path != "/v1/chat/completions" || got.auth != "Bearer tenant-bearer-key" || got.apiKey != "kong-direct-key" || got.sessionID != "sess-auth-1" {
		t.Fatalf("sync upstream headers mismatch: %+v", got)
	}

	// 2. Async /v1/inference/background forwards Authorization + apikey to SSE upstream (stream.go).
	bgPayload, _ := json.Marshal(AsyncInferRequest{
		RequestID:   "req-auth-bg-1",
		SessionID:   "sess-auth-bg-1",
		TurnIndex:   0,
		Model:       "Qwen/Qwen3-32B",
		CallbackURL: cbSrv.URL + "/infer",
		Payload:     json.RawMessage(`{"model":"Qwen/Qwen3-32B","messages":[{"role":"user","content":"stream auth"}]}`),
	})
	bgReq := httptest.NewRequest(http.MethodPost, "/v1/inference/background", bytes.NewReader(bgPayload))
	bgReq.Header.Set(headerAuthorization, "Bearer bg-virtual-key")
	bgReq.Header.Set(headerAPIKey, "bg-kong-key")
	bgRec := httptest.NewRecorder()
	srv.ServeHTTP(bgRec, bgReq)
	if bgRec.Code != http.StatusAccepted {
		t.Fatalf("background infer status = %d, body = %s", bgRec.Code, bgRec.Body.String())
	}
	select {
	case res := <-cbCh:
		if res.StatusCode != http.StatusOK || !strings.Contains(res.Payload, "auth-ok") {
			t.Fatalf("unexpected background result: %+v", res)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for background infer callback")
	}
	got = <-seenCh
	if got.path != "/v1/chat/completions" || got.auth != "Bearer bg-virtual-key" || got.apiKey != "bg-kong-key" || got.sessionID != "sess-auth-bg-1" {
		t.Fatalf("background upstream headers mismatch: %+v", got)
	}

	// 3. KV prefetch forwards incoming apikey when provided without overwriting it with default.
	preReq := httptest.NewRequest(http.MethodPost, "/v1alpha/sessions/sess-auth-1/prefetch", bytes.NewBufferString(`{}`))
	preReq.Header.Set(headerAPIKey, "prefetch-kong-key")
	preRec := httptest.NewRecorder()
	srv.ServeHTTP(preRec, preReq)
	if preRec.Code != http.StatusOK {
		t.Fatalf("prefetch status = %d, body = %s", preRec.Code, preRec.Body.String())
	}
	got = <-seenCh
	if got.path != "/v1/chat/completions" || got.auth != "" || got.apiKey != "prefetch-kong-key" || got.prefetch != "true" {
		t.Fatalf("prefetch explicit apikey mismatch: %+v", got)
	}

	// 4. KV prefetch without incoming auth uses configured UpstreamAPIKey as Bearer token.
	preDefaultReq := httptest.NewRequest(http.MethodPost, "/v1alpha/sessions/sess-auth-1/prefetch", bytes.NewBufferString(`{}`))
	preDefaultRec := httptest.NewRecorder()
	srv.ServeHTTP(preDefaultRec, preDefaultReq)
	if preDefaultRec.Code != http.StatusOK {
		t.Fatalf("prefetch default auth status = %d, body = %s", preDefaultRec.Code, preDefaultRec.Body.String())
	}
	got = <-seenCh
	if got.auth != "Bearer default-gw-token" || got.apiKey != "" || got.prefetch != "true" {
		t.Fatalf("prefetch default upstream auth mismatch: %+v", got)
	}

	// 5. Server without UpstreamAPIKey sends zero auth headers when client omits them.
	noAuthSrv, err := NewServer(Config{
		DirectStreamURL: upstream.URL,
		DefaultModel:    "Qwen/Qwen3-32B",
		RequestTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewServer(noAuth): %v", err)
	}
	defer noAuthSrv.Close()
	plainReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"Qwen/Qwen3-32B","messages":[{"role":"user","content":"plain"}]}`))
	plainRec := httptest.NewRecorder()
	noAuthSrv.ServeHTTP(plainRec, plainReq)
	if plainRec.Code != http.StatusOK {
		t.Fatalf("plain sync status = %d", plainRec.Code)
	}
	got = <-seenCh
	if got.auth != "" || got.apiKey != "" {
		t.Fatalf("expected empty auth headers when unconfigured, got: %+v", got)
	}
}
