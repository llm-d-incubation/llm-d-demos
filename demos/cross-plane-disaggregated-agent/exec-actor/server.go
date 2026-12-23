// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/llm-d-incubation/llm-d-demos/shared/go/tracelab"
)

const (
	defaultMaxBodyBytes   = 2 << 20
	defaultMaxOutputBytes = 256 << 10
	defaultExecTimeout    = 60 * time.Second
	maxExecTimeout        = 5 * time.Minute
)

// Mode selects whether exec-actor runs inside a stateful gVisor actor or inside
// the stateless Kubernetes pod pool.
type Mode string

const (
	ModeActor     Mode = "actor"
	ModeStateless Mode = "stateless"
)

func (m Mode) valid() bool {
	return m == ModeActor || m == ModeStateless
}

// Config configures the exec-actor HTTP server.
type Config struct {
	Mode         Mode
	WorkspaceDir string
	DefaultWait  time.Duration
	MaxBodyBytes int64
}

// ExecRequest is the wire payload accepted on POST /exec.
type ExecRequest struct {
	RequestID string `json:"request_id"`
	SessionID string `json:"session_id,omitempty"`
	ToolName  string `json:"tool_name"`
	ArgsJSON  string `json:"args_json,omitempty"`
	Command   string `json:"command,omitempty"`
	TimeoutMs int    `json:"timeout_ms,omitempty"`
}

// ExecResponse is the wire payload returned by POST /exec.
type ExecResponse struct {
	RequestID string  `json:"request_id"`
	ToolName  string  `json:"tool_name"`
	Mode      Mode    `json:"mode"`
	Hostname  string  `json:"hostname"`
	Stdout    string  `json:"stdout"`
	Stderr    string  `json:"stderr,omitempty"`
	ExitCode  int     `json:"exit_code"`
	ExecMs    float64 `json:"exec_ms"`
	Error     string  `json:"error,omitempty"`
}

// Server serves /ready, /healthz, and /exec for both gVisor actors and the
// stateless pod pool.
type Server struct {
	mode         Mode
	workspaceDir string
	hostname     string
	maxBodyBytes int64
	defaultExec  time.Duration
	execCount    atomic.Int64
	errorCount   atomic.Int64
	mux          *http.ServeMux
}

// NewServer validates cfg and constructs a Server.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Mode == "" {
		cfg.Mode = ModeActor
	}
	if !cfg.Mode.valid() {
		return nil, fmt.Errorf("exec-actor: invalid mode %q", cfg.Mode)
	}
	ws := strings.TrimSpace(cfg.WorkspaceDir)
	if cfg.Mode == ModeActor {
		if ws == "" {
			ws = "/workspace"
		}
		absWS, err := filepath.Abs(ws)
		if err != nil {
			return nil, fmt.Errorf("exec-actor: resolve workspace %q: %w", ws, err)
		}
		if err := os.MkdirAll(absWS, 0o755); err != nil {
			return nil, fmt.Errorf("exec-actor: mkdir workspace %q: %w", absWS, err)
		}
		ws = absWS
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultMaxBodyBytes
	}
	defTimeout := cfg.DefaultWait
	if defTimeout <= 0 {
		defTimeout = defaultExecTimeout
	}
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "exec-actor"
	}

	s := &Server{
		mode:         cfg.Mode,
		workspaceDir: ws,
		hostname:     host,
		maxBodyBytes: maxBody,
		defaultExec:  defTimeout,
		mux:          http.NewServeMux(),
	}
	s.mux.HandleFunc("GET /ready", s.handleReady)
	s.mux.HandleFunc("GET /healthz", s.handleReady)
	s.mux.HandleFunc("GET /readyz", s.handleReady)
	s.mux.HandleFunc("POST /exec", s.handleExec)
	return s, nil
}

// ServeHTTP dispatches HTTP requests.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ready":         true,
		"mode":          s.mode,
		"hostname":      s.hostname,
		"workspace_dir": s.workspaceDir,
		"exec_count":    s.execCount.Load(),
		"error_count":   s.errorCount.Load(),
	})
}

func (s *Server) handleExec(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, s.maxBodyBytes+1))
	_ = r.Body.Close()
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("read body: %v", err)})
		return
	}
	if int64(len(raw)) > s.maxBodyBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body too large"})
		return
	}

	var req ExecRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid JSON: %v", err)})
		return
	}
	req.ToolName = strings.TrimSpace(req.ToolName)
	if req.ToolName == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tool_name is required"})
		return
	}

	normTool := tracelab.NormalizeToolName(req.ToolName)
	if s.mode == ModeStateless && tracelab.IsStatefulTool(normTool) {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": fmt.Sprintf("stateless pool refuses stateful tool %q", req.ToolName),
		})
		return
	}

	timeout := s.defaultExec
	if req.TimeoutMs > 0 {
		timeout = time.Duration(req.TimeoutMs) * time.Millisecond
		if timeout > maxExecTimeout {
			timeout = maxExecTimeout
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	args := make(map[string]any)
	if trimmedArgs := strings.TrimSpace(req.ArgsJSON); trimmedArgs != "" {
		if err := json.Unmarshal([]byte(trimmedArgs), &args); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid args_json: %v", err)})
			return
		}
	}
	if req.Command != "" {
		if _, exists := args["command"]; !exists {
			args["command"] = req.Command
		}
	}

	s.execCount.Add(1)
	t0 := time.Now()
	var (
		stdout   string
		stderr   string
		exitCode int
		execErr  error
	)

	if tracelab.IsStatefulTool(normTool) {
		stdout, stderr, exitCode, execErr = s.executeStateful(ctx, normTool, args)
	} else {
		stdout, stderr, exitCode, execErr = s.executeStateless(ctx, normTool, args)
	}

	elapsedMs := round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	resp := ExecResponse{
		RequestID: req.RequestID,
		ToolName:  req.ToolName,
		Mode:      s.mode,
		Hostname:  s.hostname,
		Stdout:    stdout,
		Stderr:    stderr,
		ExitCode:  exitCode,
		ExecMs:    elapsedMs,
	}
	if execErr != nil {
		s.errorCount.Add(1)
		resp.Error = execErr.Error()
		if resp.ExitCode == 0 {
			resp.ExitCode = 1
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) executeStateful(ctx context.Context, normTool string, args map[string]any) (string, string, int, error) {
	switch normTool {
	case "bash", "shell", "shell_command", "exec_command", "exec", "run":
		cmdStr := firstString(args, "command", "cmd", "script")
		if cmdStr == "" {
			return "", "", 2, errors.New("missing required 'command' argument")
		}
		return s.runShell(ctx, cmdStr)
	case "write":
		relPath := firstString(args, "path", "file_path", "filename")
		content := firstString(args, "content", "text")
		if relPath == "" {
			return "", "", 2, errors.New("missing required 'path' argument")
		}
		return s.runWrite(relPath, content)
	case "read":
		relPath := firstString(args, "path", "file_path", "filename")
		if relPath == "" {
			return "", "", 2, errors.New("missing required 'path' argument")
		}
		return s.runRead(relPath)
	case "edit", "multiedit", "apply_patch":
		relPath := firstString(args, "path", "file_path", "filename")
		oldStr := firstString(args, "old_string", "old_str", "search")
		newStr := firstString(args, "new_string", "new_str", "replace")
		if relPath == "" || oldStr == "" {
			return "", "", 2, errors.New("edit requires 'path' and 'old_string'")
		}
		return s.runEdit(relPath, oldStr, newStr)
	case "grep":
		pattern := firstString(args, "pattern", "query", "regex")
		relPath := firstString(args, "path", "dir")
		if pattern == "" {
			return "", "", 2, errors.New("grep requires 'pattern'")
		}
		return s.runGrep(pattern, relPath)
	case "glob":
		pattern := firstString(args, "pattern", "glob")
		if pattern == "" {
			pattern = "*"
		}
		return s.runGlob(pattern)
	default:
		return "", "", 2, fmt.Errorf("unsupported stateful tool %q", normTool)
	}
}

func (s *Server) runShell(ctx context.Context, command string) (string, string, int, error) {
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", command)
	cmd.Dir = s.workspaceDir
	var outBuf, errBuf limitedBuffer
	outBuf.limit = defaultMaxOutputBytes
	errBuf.limit = defaultMaxOutputBytes
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf

	err := cmd.Run()
	if err == nil {
		return outBuf.String(), errBuf.String(), 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return outBuf.String(), errBuf.String(), exitErr.ExitCode(), nil
	}
	return outBuf.String(), errBuf.String(), 1, err
}

func (s *Server) resolveWorkspacePath(rel string) (string, error) {
	cleaned := filepath.Clean(strings.TrimSpace(rel))
	if cleaned == "" || cleaned == "." {
		return s.workspaceDir, nil
	}
	var joined string
	if filepath.IsAbs(cleaned) {
		joined = cleaned
	} else {
		joined = filepath.Join(s.workspaceDir, cleaned)
	}
	absTarget, err := filepath.Abs(joined)
	if err != nil {
		return "", err
	}
	relToRoot, err := filepath.Rel(s.workspaceDir, absTarget)
	if err != nil {
		return "", err
	}
	if relToRoot == ".." || strings.HasPrefix(relToRoot, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes workspace %q", rel, s.workspaceDir)
	}
	return absTarget, nil
}

func (s *Server) runWrite(relPath, content string) (string, string, int, error) {
	target, err := s.resolveWorkspacePath(relPath)
	if err != nil {
		return "", "", 1, err
	}
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", "", 1, err
	}
	tmp, err := os.CreateTemp(parent, ".exec-write-*")
	if err != nil {
		return "", "", 1, err
	}
	tmpName := tmp.Name()
	if _, err := tmp.WriteString(content); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return "", "", 1, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return "", "", 1, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return "", "", 1, err
	}
	if err := os.Rename(tmpName, target); err != nil {
		_ = os.Remove(tmpName)
		return "", "", 1, err
	}
	return fmt.Sprintf("wrote %d bytes to %s", len(content), target), "", 0, nil
}

func (s *Server) runRead(relPath string) (string, string, int, error) {
	target, err := s.resolveWorkspacePath(relPath)
	if err != nil {
		return "", "", 1, err
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		return "", "", 1, err
	}
	if len(raw) > defaultMaxOutputBytes {
		raw = raw[:defaultMaxOutputBytes]
	}
	return string(raw), "", 0, nil
}

func (s *Server) runEdit(relPath, oldStr, newStr string) (string, string, int, error) {
	target, err := s.resolveWorkspacePath(relPath)
	if err != nil {
		return "", "", 1, err
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		return "", "", 1, err
	}
	text := string(raw)
	if !strings.Contains(text, oldStr) {
		return "", "", 1, fmt.Errorf("old_string not found in %s", relPath)
	}
	updated := strings.Replace(text, oldStr, newStr, 1)
	return s.runWrite(relPath, updated)
}

func (s *Server) runGrep(pattern, relPath string) (string, string, int, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return "", "", 2, fmt.Errorf("invalid regex %q: %w", pattern, err)
	}
	root, err := s.resolveWorkspacePath(relPath)
	if err != nil {
		return "", "", 1, err
	}
	var lines []string
	walkErr := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		data, readErr := os.ReadFile(p)
		if readErr != nil || len(data) > 2<<20 {
			return nil
		}
		rel, _ := filepath.Rel(s.workspaceDir, p)
		for idx, line := range strings.Split(string(data), "\n") {
			if re.MatchString(line) {
				lines = append(lines, fmt.Sprintf("%s:%d:%s", rel, idx+1, line))
				if len(lines) >= 200 {
					return fs.SkipAll
				}
			}
		}
		return nil
	})
	if walkErr != nil && !errors.Is(walkErr, fs.SkipAll) {
		return "", "", 1, walkErr
	}
	return strings.Join(lines, "\n"), "", 0, nil
}

func (s *Server) runGlob(pattern string) (string, string, int, error) {
	fullPattern := filepath.Join(s.workspaceDir, pattern)
	matches, err := filepath.Glob(fullPattern)
	if err != nil {
		return "", "", 2, err
	}
	relMatches := make([]string, 0, len(matches))
	for _, m := range matches {
		rel, err := filepath.Rel(s.workspaceDir, m)
		if err == nil {
			relMatches = append(relMatches, rel)
		}
	}
	return strings.Join(relMatches, "\n"), "", 0, nil
}

func (s *Server) executeStateless(ctx context.Context, normTool string, args map[string]any) (string, string, int, error) {
	if ctx.Err() != nil {
		return "", "", 1, ctx.Err()
	}
	result := map[string]any{
		"tool":      normTool,
		"executed":  "stateless-pod-pool",
		"pod":       s.hostname,
		"timestamp": time.Now().UTC().Format(time.RFC3339Nano),
	}
	switch normTool {
	case "websearch":
		query := firstString(args, "query", "q", "search")
		result["query"] = query
		result["results"] = []map[string]string{
			{
				"title":   "Kubernetes Gateway API Inference Extension and llm-d Reference",
				"snippet": fmt.Sprintf("Indexed technical summary for query %q served by stateless pool pod %s.", query, s.hostname),
			},
			{
				"title":   "Agent Substrate gVisor Snapshot and Restore Operations",
				"snippet": "Memory-fidelity snapshots allow rapid actor suspension during long LLM inference waits without losing workspace state.",
			},
		}
	case "webfetch":
		targetURL := firstString(args, "url", "uri")
		result["url"] = targetURL
		result["summary"] = fmt.Sprintf("Stateless fetch digest prepared for %q on pod %s.", targetURL, s.hostname)
	case "todowrite", "update_plan":
		result["status"] = "plan_recorded"
		if items, ok := args["todos"]; ok {
			result["todos"] = items
		} else if plan, ok := args["plan"]; ok {
			result["plan"] = plan
		} else if explanation, ok := args["explanation"]; ok {
			result["explanation"] = explanation
		}
	case "askuserquestion":
		result["question"] = firstString(args, "question", "prompt")
		result["answer"] = "Proceed with automated verification and report concrete benchmark measurements."
	default:
		result["args"] = args
		result["status"] = "ok"
	}

	encoded, err := json.Marshal(result)
	if err != nil {
		return "", "", 1, err
	}
	return string(encoded), "", 0, nil
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					return trimmed
				}
			}
		}
	}
	return ""
}

type limitedBuffer struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	origLen := len(p)
	remaining := b.limit - b.buf.Len()
	if remaining <= 0 {
		b.truncated = true
		return origLen, nil
	}
	if len(p) > remaining {
		b.buf.Write(p[:remaining])
		b.truncated = true
		return origLen, nil
	}
	b.buf.Write(p)
	return origLen, nil
}

func (b *limitedBuffer) String() string {
	if b.truncated {
		return b.buf.String() + "\n...[truncated]"
	}
	return b.buf.String()
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
