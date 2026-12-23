# SPDX-License-Identifier: Apache-2.0
# ==============================================================================
# Disaggregated Coding Agent Demo (Topology 2, Part 1)
# Declarative Live Kubernetes Deployment & Verification Makefile
# ==============================================================================

SHELL := /bin/bash
PYTHON ?= python3
FRONTEND ?=
AI_GATEWAY ?= none
AI_GATEWAY_NAMESPACE ?= ai-gateway
DEPLOY_AI_GATEWAY ?= false

.PHONY: help verify deploy teardown

help: ## Show available commands for this demo
	@echo "=============================================================================="
	@echo "  Disaggregated Coding Agent Demo (Topology 2, llm-d + ate-env)"
	@echo "=============================================================================="
	@echo ""
	@echo "Verification:"
	@echo "  make verify     Run Python compile, negative & dry-run manifest, zero-Go & SPDX checks"
	@echo ""
	@echo "Live Cluster Deployment (Kubernetes + Agent Substrate ate-env + llm-d):"
	@echo "  make deploy FRONTEND=<adk-web|kagent|librechat> [AI_GATEWAY=none|kong|litellm] [DEPLOY_AI_GATEWAY=true]"
	@echo "  make teardown FRONTEND=<adk-web|kagent|librechat> [AI_GATEWAY=none|kong|litellm] [DEPLOY_AI_GATEWAY=true]"
	@echo "=============================================================================="

verify: ## Run offline Python checks, negative fail-fast checks, dry-run matrix, zero-Go & SPDX checks
	@$(PYTHON) -m py_compile \
	  frontends/adk-web/topo2_agent/__init__.py \
	  frontends/adk-web/topo2_agent/agent.py
	@bash -n deploy/deploy.sh ../../shared/deploy/lib.sh
	@if FRONTEND= ./deploy/deploy.sh --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --dry-run without --frontend to fail fast" >&2; \
	  exit 1; \
	fi
	@if ./deploy/deploy.sh --frontend adk-web --ai-gateway invalid --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --ai-gateway invalid to fail fast" >&2; \
	  exit 1; \
	fi
	@if ./deploy/deploy.sh --frontend adk-web --ai-gateway none --deploy-ai-gateway --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --deploy-ai-gateway with --ai-gateway none to fail fast" >&2; \
	  exit 1; \
	fi
	@for gw in none kong litellm; do \
	  case "$${gw}" in \
	    none) expected_url="http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80/v1" ;; \
	    kong) expected_url="http://kong-gateway-proxy.ai-gateway.svc.cluster.local:80/v1" ;; \
	    litellm) expected_url="http://litellm.ai-gateway.svc.cluster.local:4000/v1" ;; \
	  esac; \
	  AI_GATEWAY_API_KEY="demo-gw-verify-key" ./deploy/deploy.sh --frontend adk-web --ai-gateway "$${gw}" --dry-run | $(PYTHON) -c 'import sys, yaml; raw=sys.stdin.read(); docs=[d for d in yaml.safe_load_all(raw) if d]; assert len(docs) == 4, f"expected 4 K8s objects for adk-web/$${gw}, got {len(docs)}"; assert sys.argv[1] in raw, f"missing expected URL {sys.argv[1]} for adk-web/$${gw}"; assert "/v1/v1" not in raw, "duplicate /v1 suffix"; assert "demo-gw-verify-key" in raw, "missing AI_GATEWAY_API_KEY propagation in adk-web"' "$${expected_url}"; \
	  AI_GATEWAY_API_KEY="demo-gw-verify-key" ./deploy/deploy.sh --frontend kagent --ai-gateway "$${gw}" --dry-run | $(PYTHON) -c 'import sys, yaml; raw=sys.stdin.read(); docs=[d for d in yaml.safe_load_all(raw) if d]; assert len(docs) == 7, f"expected 7 YAML docs for kagent/$${gw}, got {len(docs)}"; assert sys.argv[1] in raw, f"missing expected URL {sys.argv[1]} for kagent/$${gw}"; assert "/v1/v1" not in raw, "duplicate /v1 suffix"; assert "demo-gw-verify-key" in raw, "missing AI_GATEWAY_API_KEY propagation in kagent"' "$${expected_url}"; \
	  AI_GATEWAY_API_KEY="demo-gw-verify-key" ./deploy/deploy.sh --frontend librechat --ai-gateway "$${gw}" --dry-run | $(PYTHON) -c 'import sys, yaml; raw=sys.stdin.read(); docs=[d for d in yaml.safe_load_all(raw) if d]; assert len(docs) == 7, f"expected 7 K8s objects for librechat/$${gw}, got {len(docs)}"; assert sys.argv[1] in raw, f"missing expected URL {sys.argv[1]} for librechat/$${gw}"; assert "/v1/v1" not in raw, "duplicate /v1 suffix"; assert "demo-gw-verify-key" in raw, "missing AI_GATEWAY_API_KEY propagation in librechat"' "$${expected_url}"; \
	done
	@AI_GATEWAY_API_KEY="demo-gw-verify-key" ./deploy/deploy.sh --frontend adk-web --ai-gateway kong --deploy-ai-gateway --dry-run | $(PYTHON) -c 'import sys, yaml; raw=sys.stdin.read(); docs=[d for d in yaml.safe_load_all(raw) if d]; assert len(docs) == 16, f"expected 16 docs with kong gateway + adk-web, got {len(docs)}"; assert "bearer-to-apikey" in raw'
	@AI_GATEWAY_API_KEY="demo-gw-verify-key" ./deploy/deploy.sh --frontend adk-web --ai-gateway litellm --deploy-ai-gateway --dry-run | $(PYTHON) -c 'import sys, yaml; raw=sys.stdin.read(); docs=[d for d in yaml.safe_load_all(raw) if d]; assert len(docs) == 9, f"expected 9 docs with litellm gateway + adk-web, got {len(docs)}"; assert "forward_client_headers_to_llm_api" in raw'
	@$(PYTHON) -c 'import pathlib; root=pathlib.Path("."); \
	  go_files=[p for p in sorted(root.rglob("*.go")) if p.is_file()]; \
	  assert not go_files, f"Part 1 must contain zero Go files, found: {go_files}"; \
	  exts={".py",".sh"}; names={"Dockerfile","Makefile"}; \
	  files=[p for p in sorted(root.rglob("*")) if p.is_file() and (p.suffix in exts or p.name in names) and "__pycache__" not in p.parts]; \
	  missing=[str(p) for p in files if "SPDX-License-Identifier: Apache-2.0" not in p.read_text(encoding="utf-8", errors="ignore")[:400]]; \
	  assert not missing, f"Missing SPDX Apache-2.0 header: {missing}"; \
	  print(f"OK: {len(files)} source files passed py_compile, negative fail-fast, dry-run (adk-web/kagent/librechat x none/kong/litellm), zero-Go, and SPDX Apache-2.0 checks.")'

deploy: ## Deploy stack (requires FRONTEND=adk-web|kagent|librechat; optional AI_GATEWAY=none|kong|litellm)
	./deploy/deploy.sh \
	  $(if $(strip $(FRONTEND)),--frontend "$(strip $(FRONTEND))",) \
	  --ai-gateway "$(strip $(AI_GATEWAY))" \
	  --ai-gateway-namespace "$(strip $(AI_GATEWAY_NAMESPACE))" \
	  $(if $(filter true 1 yes,$(strip $(DEPLOY_AI_GATEWAY))),--deploy-ai-gateway,)

teardown: ## Tear down deployed workloads (requires FRONTEND=adk-web|kagent|librechat)
	./deploy/deploy.sh \
	  $(if $(strip $(FRONTEND)),--frontend "$(strip $(FRONTEND))",) \
	  --ai-gateway "$(strip $(AI_GATEWAY))" \
	  --ai-gateway-namespace "$(strip $(AI_GATEWAY_NAMESPACE))" \
	  $(if $(filter true 1 yes,$(strip $(DEPLOY_AI_GATEWAY))),--deploy-ai-gateway,) \
	  --teardown
