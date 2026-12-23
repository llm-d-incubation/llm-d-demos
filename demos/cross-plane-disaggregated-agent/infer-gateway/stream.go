// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/llm-d-incubation/llm-d-demos/shared/go/tracelab"
)

// Frame1Notification notifies callers when SSE decoding emits the first tool call.
type Frame1Notification struct {
	RequestID string `json:"request_id,omitempty"`
	SessionID string `json:"session_id"`
	TurnIndex int    `json:"turn_index"`
	ToolName  string `json:"tool_name"`
	Stateful  bool   `json:"stateful"`
}

type sseToolCallBuilder struct {
	Index    int
	ID       string
	Type     string
	FuncName string
	FuncArgs strings.Builder
}

type sseChunk struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	Model   string `json:"model"`
	Choices []struct {
		Index int `json:"index"`
		Delta struct {
			Role             string `json:"role"`
			Content          string `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
			ToolCalls        []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage json.RawMessage `json:"usage"`
}

// executeDirectStream streams real SSE chunks from agent-substrate-epp / vLLM,
// detects the real Frame-1 delta.tool_calls chunk as soon as Qwen3-32B emits
// it, POSTs Frame1Notification to req.Frame1CallbackURL immediately, and posts
// the reassembled ResultMessage to req.CallbackURL when [DONE] arrives.
func (s *Server) executeDirectStream(req AsyncInferRequest, preparedPayload []byte, auth authHeaders) {
	ctx, cancel := context.WithTimeout(s.ctx, s.requestTimeout)
	defer cancel()

	streamBody, err := injectStreamOptions(preparedPayload)
	if err != nil {
		s.deliverResult(ctx, req.CallbackURL, ResultMessage{
			ID:           req.RequestID,
			StatusCode:   http.StatusBadRequest,
			ErrorCode:    "INVALID_REQUEST",
			ErrorMessage: fmt.Sprintf("prepare stream payload: %v", err),
		})
		return
	}

	endpointPath := strings.TrimSpace(req.Endpoint)
	if endpointPath == "" {
		endpointPath = "/v1/chat/completions"
	}
	if !strings.HasPrefix(endpointPath, "/") {
		endpointPath = "/" + endpointPath
	}

	targetURL := s.directStreamURL + endpointPath
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(streamBody))
	if err != nil {
		s.deliverResult(ctx, req.CallbackURL, ResultMessage{
			ID:           req.RequestID,
			ErrorCode:    "INFERENCE_ERROR",
			ErrorMessage: err.Error(),
		})
		return
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	httpReq.Header.Set(headerSessionID, req.SessionID)
	httpReq.Header.Set(headerLegacySessionID, req.SessionID)
	httpReq.Header.Set(headerHermesSessionID, req.SessionID)
	httpReq.Header.Set(headerInferenceObj, "premium-traffic")
	s.applyUpstreamAuthHeaders(httpReq.Header, auth)

	resp, err := s.streamClient.Do(httpReq)
	if err != nil {
		s.streamErrors.Add(1)
		s.deliverResult(ctx, req.CallbackURL, ResultMessage{
			ID:           req.RequestID,
			ErrorCode:    "INFERENCE_ERROR",
			ErrorMessage: fmt.Sprintf("stream upstream %s failed: %v", targetURL, err),
		})
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		s.streamErrors.Add(1)
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, s.maxBodyBytes))
		s.deliverResult(ctx, req.CallbackURL, ResultMessage{
			ID:           req.RequestID,
			StatusCode:   resp.StatusCode,
			Payload:      string(errBody),
			ContentType:  resp.Header.Get("Content-Type"),
			ErrorMessage: fmt.Sprintf("upstream returned HTTP %d", resp.StatusCode),
		})
		return
	}

	contentType := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type")))
	if !strings.HasPrefix(contentType, "text/event-stream") {
		rawResp, err := io.ReadAll(io.LimitReader(resp.Body, s.maxBodyBytes))
		if err != nil {
			s.streamErrors.Add(1)
			s.deliverResult(ctx, req.CallbackURL, ResultMessage{
				ID:           req.RequestID,
				ErrorCode:    "INFERENCE_ERROR",
				ErrorMessage: fmt.Sprintf("read non-stream response: %v", err),
			})
			return
		}
		if req.Frame1CallbackURL != "" {
			if toolName := extractFirstToolNameFromCompletion(rawResp); toolName != "" {
				s.fireFrame1Async(req, toolName)
			}
		}
		s.recordSessionPrefix(req.SessionID, preparedPayload, rawResp)
		s.deliverResult(ctx, req.CallbackURL, ResultMessage{
			ID:          req.RequestID,
			StatusCode:  resp.StatusCode,
			Payload:     string(rawResp),
			ContentType: "application/json",
		})
		return
	}

	assembled, frame1Detected, frame1Tool, parseErr := s.consumeSSEStream(resp.Body, req)
	if parseErr != nil {
		s.streamErrors.Add(1)
		s.deliverResult(ctx, req.CallbackURL, ResultMessage{
			ID:           req.RequestID,
			ErrorCode:    "INFERENCE_ERROR",
			ErrorMessage: fmt.Sprintf("parse SSE stream: %v", parseErr),
		})
		return
	}

	s.recordSessionPrefix(req.SessionID, preparedPayload, assembled)
	hdrs := map[string]string{
		"x-frame1-detected": fmt.Sprintf("%t", frame1Detected),
	}
	if frame1Tool != "" {
		hdrs["x-frame1-tool-name"] = frame1Tool
	}
	s.deliverResult(ctx, req.CallbackURL, ResultMessage{
		ID:          req.RequestID,
		StatusCode:  http.StatusOK,
		Payload:     string(assembled),
		ContentType: "application/json",
		Headers:     hdrs,
	})
}

func (s *Server) consumeSSEStream(body io.Reader, req AsyncInferRequest) ([]byte, bool, string, error) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var (
		compID       string
		model        = req.Model
		created      = time.Now().Unix()
		role         = "assistant"
		finishReason string
		contentBuf   strings.Builder
		reasonBuf    strings.Builder
		toolCalls    = make(map[int]*sseToolCallBuilder)
		usageRaw     json.RawMessage
		frame1Sent   bool
		frame1Tool   string
	)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "" {
			continue
		}
		if data == "[DONE]" {
			break
		}

		var chunk sseChunk
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			continue
		}
		if chunk.ID != "" && compID == "" {
			compID = chunk.ID
		}
		if chunk.Model != "" {
			model = chunk.Model
		}
		if chunk.Created != 0 {
			created = chunk.Created
		}
		if len(chunk.Usage) > 0 && string(chunk.Usage) != "null" {
			usageRaw = chunk.Usage
		}
		for _, ch := range chunk.Choices {
			if ch.Index != 0 {
				continue
			}
			if ch.Delta.Role != "" {
				role = ch.Delta.Role
			}
			if ch.Delta.Content != "" {
				contentBuf.WriteString(ch.Delta.Content)
			}
			if ch.Delta.ReasoningContent != "" {
				reasonBuf.WriteString(ch.Delta.ReasoningContent)
			}
			for _, tc := range ch.Delta.ToolCalls {
				b, ok := toolCalls[tc.Index]
				if !ok {
					b = &sseToolCallBuilder{Index: tc.Index, Type: "function"}
					toolCalls[tc.Index] = b
				}
				if tc.ID != "" {
					b.ID = tc.ID
				}
				if tc.Type != "" {
					b.Type = tc.Type
				}
				if tc.Function.Name != "" {
					b.FuncName += tc.Function.Name
				}
				if tc.Function.Arguments != "" {
					b.FuncArgs.WriteString(tc.Function.Arguments)
				}
				// Frame-1 Early Notification: fire the instant the first
				// tool_call emits its function name during SSE decode.
				if !frame1Sent && strings.TrimSpace(b.FuncName) != "" {
					frame1Sent = true
					frame1Tool = strings.TrimSpace(b.FuncName)
					if req.Frame1CallbackURL != "" {
						s.fireFrame1Async(req, frame1Tool)
					}
				}
			}
			if ch.FinishReason != "" {
				finishReason = ch.FinishReason
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, frame1Sent, frame1Tool, err
	}

	if compID == "" {
		compID = "chatcmpl-" + req.RequestID
	}
	if model == "" {
		model = s.defaultModel
	}
	msg := map[string]any{
		"role": role,
	}
	if contentBuf.Len() > 0 {
		msg["content"] = contentBuf.String()
	} else {
		msg["content"] = nil
	}
	if reasonBuf.Len() > 0 {
		msg["reasoning_content"] = reasonBuf.String()
	}

	if len(toolCalls) > 0 {
		indices := make([]int, 0, len(toolCalls))
		for idx := range toolCalls {
			indices = append(indices, idx)
		}
		sort.Ints(indices)
		tcs := make([]map[string]any, 0, len(indices))
		for _, idx := range indices {
			b := toolCalls[idx]
			id := b.ID
			if id == "" {
				id = fmt.Sprintf("call_%s_%d", req.RequestID, idx)
			}
			typ := b.Type
			if typ == "" {
				typ = "function"
			}
			tcs = append(tcs, map[string]any{
				"id":   id,
				"type": typ,
				"function": map[string]any{
					"name":      strings.TrimSpace(b.FuncName),
					"arguments": b.FuncArgs.String(),
				},
			})
		}
		msg["tool_calls"] = tcs
		if finishReason == "" {
			finishReason = "tool_calls"
		}
	}
	if finishReason == "" {
		finishReason = "stop"
	}

	completion := map[string]any{
		"id":      compID,
		"object":  "chat.completion",
		"created": created,
		"model":   model,
		"choices": []map[string]any{
			{
				"index":         0,
				"message":       msg,
				"finish_reason": finishReason,
			},
		},
	}
	if len(usageRaw) > 0 {
		completion["usage"] = usageRaw
	}
	encoded, err := json.Marshal(completion)
	if err != nil {
		return nil, frame1Sent, frame1Tool, err
	}
	return encoded, frame1Sent, frame1Tool, nil
}

func (s *Server) fireFrame1Async(req AsyncInferRequest, toolName string) {
	stateful := tracelab.IsStatefulTool(toolName)
	notif := Frame1Notification{
		RequestID: req.RequestID,
		SessionID: req.SessionID,
		TurnIndex: req.TurnIndex,
		ToolName:  toolName,
		Stateful:  stateful,
	}
	raw, err := json.Marshal(notif)
	if err != nil {
		return
	}
	s.frame1SentCount.Add(1)
	if stateful {
		s.frame1StatefulCount.Add(1)
	} else {
		s.frame1StatelessCount.Add(1)
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
		defer cancel()
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, req.Frame1CallbackURL, bytes.NewReader(raw))
		if err != nil {
			s.frame1Errors.Add(1)
			return
		}
		httpReq.Header.Set("Content-Type", "application/json")
		resp, err := s.httpClient.Do(httpReq)
		if err != nil {
			s.frame1Errors.Add(1)
			return
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
		_ = resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			s.frame1Errors.Add(1)
		}
	}()
}

func (s *Server) deliverResult(ctx context.Context, callbackURL string, res ResultMessage) {
	if err := s.postJSONWithRetry(ctx, callbackURL, res); err != nil {
		s.callbackErrors.Add(1)
	}
}

func injectStreamOptions(rawPayload []byte) ([]byte, error) {
	var m map[string]any
	if err := json.Unmarshal(rawPayload, &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = make(map[string]any)
	}
	m["stream"] = true
	if _, exists := m["stream_options"]; !exists {
		m["stream_options"] = map[string]any{"include_usage": true}
	}
	return json.Marshal(m)
}

func extractFirstToolNameFromCompletion(raw []byte) string {
	var parsed struct {
		Choices []struct {
			Message struct {
				ToolCalls []struct {
					Function struct {
						Name string `json:"name"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return ""
	}
	if len(parsed.Choices) > 0 && len(parsed.Choices[0].Message.ToolCalls) > 0 {
		return strings.TrimSpace(parsed.Choices[0].Message.ToolCalls[0].Function.Name)
	}
	return ""
}
