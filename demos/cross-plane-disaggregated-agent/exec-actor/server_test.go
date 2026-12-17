// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestActorModeShellAndFileTools(t *testing.T) {
	ws := t.TempDir()
	srv, err := NewServer(Config{Mode: ModeActor, WorkspaceDir: ws})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// Ready probe
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /ready status = %d, want 200", rec.Code)
	}

	// Write a file
	writeResp := doExec(t, srv, ExecRequest{
		RequestID: "r1",
		ToolName:  "Write",
		ArgsJSON:  `{"path":"hello.txt","content":"alpha beta"}`,
	})
	if writeResp.ExitCode != 0 || !strings.Contains(writeResp.Stdout, "wrote 10 bytes") {
		t.Fatalf("unexpected write resp: %+v", writeResp)
	}

	// Edit the file
	editResp := doExec(t, srv, ExecRequest{
		RequestID: "r2",
		ToolName:  "Edit",
		ArgsJSON:  `{"path":"hello.txt","old_string":"beta","new_string":"gamma"}`,
	})
	if editResp.ExitCode != 0 {
		t.Fatalf("unexpected edit resp: %+v", editResp)
	}

	// Read back
	readResp := doExec(t, srv, ExecRequest{
		RequestID: "r3",
		ToolName:  "Read",
		ArgsJSON:  `{"path":"hello.txt"}`,
	})
	if readResp.ExitCode != 0 || readResp.Stdout != "alpha gamma" {
		t.Fatalf("unexpected read resp: %+v", readResp)
	}

	// Real shell execution
	bashResp := doExec(t, srv, ExecRequest{
		RequestID: "r4",
		ToolName:  "Bash",
		ArgsJSON:  `{"command":"cat hello.txt && echo '' && expr 21 + 21"}`,
	})
	if bashResp.ExitCode != 0 || !strings.Contains(bashResp.Stdout, "alpha gamma") || !strings.Contains(bashResp.Stdout, "42") {
		t.Fatalf("unexpected bash resp: %+v", bashResp)
	}

	// Path traversal rejected
	escapeResp := doExec(t, srv, ExecRequest{
		RequestID: "r5",
		ToolName:  "Read",
		ArgsJSON:  `{"path":"../../etc/passwd"}`,
	})
	if escapeResp.ExitCode == 0 || !strings.Contains(escapeResp.Error, "escapes workspace") {
		t.Fatalf("expected workspace escape rejection, got %+v", escapeResp)
	}
}

func TestStatelessModeRejectsStatefulTools(t *testing.T) {
	srv, err := NewServer(Config{Mode: ModeStateless})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// Stateless WebSearch succeeds
	okResp := doExec(t, srv, ExecRequest{
		RequestID: "s1",
		ToolName:  "WebSearch",
		ArgsJSON:  `{"query":"llm-d agent substrate"}`,
	})
	if okResp.ExitCode != 0 || !strings.Contains(okResp.Stdout, "stateless-pod-pool") {
		t.Fatalf("unexpected stateless resp: %+v", okResp)
	}

	// Stateful Bash is refused with 400
	body, _ := json.Marshal(ExecRequest{
		RequestID: "s2",
		ToolName:  "Bash",
		ArgsJSON:  `{"command":"id"}`,
	})
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/exec", bytes.NewReader(body)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for stateful tool on stateless pool, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func doExec(t *testing.T, srv *Server, req ExecRequest) ExecResponse {
	t.Helper()
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/exec", bytes.NewReader(raw)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /exec status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var resp ExecResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal resp: %v", err)
	}
	return resp
}
