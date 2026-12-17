# SPDX-License-Identifier: Apache-2.0
# ==============================================================================
# Cross-Plane Always-On Agent Optimization Demo (Part 2 Delta Overlay)
# Verification, Live Deployment & Benchmark Makefile
# ==============================================================================

SHELL := /bin/bash
PYTHON ?= python3
UV ?= $(shell command -v uv 2>/dev/null || ([ -x "$(HOME)/.local/bin/uv" ] && echo "$(HOME)/.local/bin/uv"))
BASE_DIR ?= ../always-on-sandboxed-agent

.PHONY: help verify deploy deploy-overlay teardown benchmark

help: ## Show available commands for this demo
	@echo "=============================================================================="
	@echo "  Cross-Plane Always-On Agent Optimization Demo (Part 2 Delta)"
	@echo "=============================================================================="
	@echo ""
	@echo "Layers cross-plane additions (router-plugin, actor-shim, xplane CPO, bench)"
	@echo "on top of Part 1 ($(BASE_DIR))."
	@echo ""
	@echo "Verification:"
	@echo "  make verify          Run Go race tests, Python compile, manifest, JSON & SPDX checks"
	@echo ""
	@echo "Live Cluster Deployment & Capacity Benchmarks:"
	@echo "  make deploy FRONTEND=adk-web|kagent|librechat  Deploy Part 1 ($(BASE_DIR)) + Part 2 overlay"
	@echo "  make deploy-overlay  Deploy ONLY Part 2 overlay onto running Part 1 namespace"
	@echo "  make benchmark       Run live fixed-capacity sweep (bench/run_live_gke_capacity_bench.py)"
	@echo "  make teardown        Delete Part 2 cross-plane workloads from NAMESPACE"
	@echo "                       (Full teardown: ./deploy/deploy.sh --with-base --frontend <fe> --teardown)"
	@echo "=============================================================================="

verify: ## Run offline Go tests, Python compile, manifest, JSON, and SPDX checks
	@cd router-plugin && go test -race -count=1 ./...
	@$(PYTHON) -m py_compile \
	  actor-shim/cpo_retry_hook.py \
	  actor-shim/test_cpo_retry_hook.py \
	  bench/run_live_gke_capacity_bench.py \
	  bench/run_tracelab_ablation.py \
	  bench/cpo_e2e_bench.py \
	  bench/generate_charts.py \
	  bench/generate_live_gke_charts.py \
	  bench/test_ablation.py
	@bash -n deploy/deploy.sh
	@./deploy/deploy.sh --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 5, f"expected 5 cross-plane K8s objects, got {len(docs)}"'
	@if FRONTEND= ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --with-base --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --with-base --dry-run without --frontend to fail fast" >&2; \
	  exit 1; \
	fi
	@if [ -x "$(BASE_DIR)/deploy/deploy.sh" ]; then \
	  for fe in adk-web kagent librechat; do \
	    ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --frontend "$$fe" --with-base --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) >= 11, f"expected >=11 stacked YAML docs, got {len(docs)}"'; \
	  done; \
	  echo "OK: verified stacked --with-base --dry-run across adk-web, kagent, and librechat."; \
	else \
	  echo "INFO: Part 1 base not found at $(BASE_DIR); standalone Part 2 --dry-run validated (5 objects)."; \
	fi
	@$(PYTHON) -c 'import json, pathlib; \
	  targets=[pathlib.Path("deploy/observability/grafana-cross-plane-dashboard.json"), *sorted(pathlib.Path("bench/results").glob("*.json"))]; \
	  [json.loads(p.read_text(encoding="utf-8")) for p in targets]; \
	  print(f"OK: validated {len(targets)} JSON files.")'
	@$(PYTHON) -c 'import pathlib; root=pathlib.Path("."); \
	  exts={".py",".sh",".go"}; names={"Dockerfile","Makefile"}; \
	  files=[p for p in sorted(root.rglob("*")) if p.is_file() and (p.suffix in exts or p.name in names) and "__pycache__" not in p.parts]; \
	  missing=[str(p) for p in files if "SPDX-License-Identifier: Apache-2.0" not in p.read_text(encoding="utf-8", errors="ignore")[:400]]; \
	  assert not missing, f"Missing SPDX Apache-2.0 header: {missing}"; \
	  print(f"OK: {len(files)} source files passed Go race tests, syntax, manifest, and SPDX Apache-2.0 checks.")'
	@if $(PYTHON) -c "import aiohttp, httpx, pytest" >/dev/null 2>&1; then \
	  $(PYTHON) -m pytest -q actor-shim/test_cpo_retry_hook.py; \
	  if [ -n "$$DATASET_PATH" ] && [ -f "$$DATASET_PATH" ]; then \
	    $(PYTHON) -m pytest -q bench/test_ablation.py; \
	  else \
	    $(PYTHON) -m pytest -q bench/test_ablation.py -k "cpo_e2e_bench or router_proxy or plane_a_threshold"; \
	  fi; \
	elif [ -n "$(UV)" ]; then \
	  $(UV) run --with aiohttp --with httpx --with pytest pytest -q actor-shim/test_cpo_retry_hook.py; \
	  if [ -n "$$DATASET_PATH" ] && [ -f "$$DATASET_PATH" ]; then \
	    $(UV) run --with pytest pytest -q bench/test_ablation.py; \
	  else \
	    $(UV) run --with pytest pytest -q bench/test_ablation.py -k "cpo_e2e_bench or router_proxy or plane_a_threshold"; \
	  fi; \
	else \
	  echo "ERROR: pytest, aiohttp, and httpx are required for 'make verify' (install them in $(PYTHON) or install uv)." >&2; \
	  exit 1; \
	fi

deploy: ## Deploy Part 1 base (requires FRONTEND=adk-web|kagent|librechat) + Part 2 overlay
	./deploy/deploy.sh --base-dir "$(BASE_DIR)" --frontend "$(FRONTEND)"

deploy-overlay: ## Deploy ONLY Part 2 cross-plane overlay onto a running Part 1 namespace
	./deploy/deploy.sh --overlay-only

teardown: ## Remove Part 2 cross-plane workloads from NAMESPACE (overlay only)
	./deploy/deploy.sh --teardown

benchmark: ## Run live fixed-capacity concurrent-session benchmark (requires live cluster)
	$(PYTHON) bench/run_live_gke_capacity_bench.py
