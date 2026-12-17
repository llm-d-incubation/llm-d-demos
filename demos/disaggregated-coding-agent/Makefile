# SPDX-License-Identifier: Apache-2.0
# ==============================================================================
# Disaggregated Coding Agent Demo (Topology 2, Part 1)
# Declarative Live Kubernetes Deployment & Verification Makefile
# ==============================================================================

SHELL := /bin/bash
PYTHON ?= python3
FRONTEND ?=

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
	@echo "  make deploy FRONTEND=<adk-web|kagent|librechat>    Deploy stack (FRONTEND required)"
	@echo "  make teardown FRONTEND=<adk-web|kagent|librechat>  Delete deployed workloads (FRONTEND required)"
	@echo "=============================================================================="

verify: ## Run offline Python checks, negative fail-fast check, dry-run manifests, zero-Go & SPDX checks
	@$(PYTHON) -m py_compile \
	  frontends/adk-web/topo2_agent/__init__.py \
	  frontends/adk-web/topo2_agent/agent.py
	@bash -n deploy/deploy.sh ../../shared/deploy/lib.sh
	@if FRONTEND= ./deploy/deploy.sh --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --dry-run without --frontend to fail fast" >&2; \
	  exit 1; \
	fi
	@./deploy/deploy.sh --frontend adk-web --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 4, f"expected 4 K8s objects for adk-web, got {len(docs)}"'
	@./deploy/deploy.sh --frontend kagent --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 7, f"expected 7 YAML docs for kagent, got {len(docs)}"'
	@./deploy/deploy.sh --frontend librechat --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 7, f"expected 7 K8s objects for librechat, got {len(docs)}"'
	@$(PYTHON) -c 'import pathlib; root=pathlib.Path("."); \
	  go_files=[p for p in sorted(root.rglob("*.go")) if p.is_file()]; \
	  assert not go_files, f"Part 1 must contain zero Go files, found: {go_files}"; \
	  exts={".py",".sh"}; names={"Dockerfile","Makefile"}; \
	  files=[p for p in sorted(root.rglob("*")) if p.is_file() and (p.suffix in exts or p.name in names) and "__pycache__" not in p.parts]; \
	  missing=[str(p) for p in files if "SPDX-License-Identifier: Apache-2.0" not in p.read_text(encoding="utf-8", errors="ignore")[:400]]; \
	  assert not missing, f"Missing SPDX Apache-2.0 header: {missing}"; \
	  print(f"OK: {len(files)} source files passed py_compile, negative fail-fast, dry-run (adk-web/kagent/librechat), zero-Go, and SPDX Apache-2.0 checks.")'

deploy: ## Deploy stack (requires FRONTEND=adk-web|kagent|librechat)
	./deploy/deploy.sh $(if $(strip $(FRONTEND)),--frontend "$(strip $(FRONTEND))",)

teardown: ## Tear down deployed workloads (requires FRONTEND=adk-web|kagent|librechat)
	./deploy/deploy.sh $(if $(strip $(FRONTEND)),--frontend "$(strip $(FRONTEND))",) --teardown
