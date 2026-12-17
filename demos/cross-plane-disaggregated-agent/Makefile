# SPDX-License-Identifier: Apache-2.0
# ==============================================================================
# Cross-Plane Disaggregated Agent Optimization Demo (Topology 2, Part 2)
# Go Services, Optimization Overlay, Live Deployment & Capacity Benchmark Makefile
# ==============================================================================

SHELL := /bin/bash
PYTHON ?= python3
FRONTEND ?=
BASE_DIR ?= ../disaggregated-coding-agent
NAMESPACE ?= topo2-agent
KUBE_CONTEXT ?=
VLLM_POD_IPS ?=
BENCH_OUTPUT ?= /tmp/live_gke_topo2_results.json
KUBECTL_ATE ?= $(shell command -v kubectl-ate 2>/dev/null || true)
KCTL := kubectl $(if $(strip $(KUBE_CONTEXT)),--context="$(strip $(KUBE_CONTEXT))",)

.PHONY: help verify deploy deploy-overlay teardown benchmark charts

help: ## Show available commands for this demo
	@echo "=============================================================================="
	@echo "  Cross-Plane Disaggregated Agent Optimization Demo (Topology 2, Part 2)"
	@echo "=============================================================================="
	@echo ""
	@echo "Verification:"
	@echo "  make verify          Run Go race tests, Python compile, unittest, dry-run & SPDX checks"
	@echo ""
	@echo "Live Cluster Deployment & Benchmarks (reuses $(BASE_DIR) frontends):"
	@echo "  make deploy FRONTEND=<adk-web|kagent|librechat>  Deploy Part 1 base + Part 2 overlay"
	@echo "  make deploy-overlay                             Deploy Part 2 overlay only (no FRONTEND)"
	@echo "  make benchmark                                  Run live fixed-capacity sweep"
	@echo "  make charts                                     Regenerate PNG charts in docs/images/"
	@echo "  make teardown                                   Remove Part 2 overlay (add --with-base --frontend ... for Part 1)"
	@echo "=============================================================================="

verify: ## Run offline Go race tests, Python compile, unittest, negative & dry-run, JSON & SPDX checks
	@go test -race -count=1 ./...
	@$(PYTHON) -m py_compile \
	  bench/run_live_gke_topo2_bench.py \
	  bench/generate_charts.py \
	  bench/test_topo2_bench.py
	@$(PYTHON) -m unittest bench/test_topo2_bench.py
	@bash -n deploy/deploy.sh ../../shared/deploy/lib.sh
	@./deploy/deploy.sh --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) >= 16, f"expected >=16 Part 2 K8s objects, got {len(docs)}"'
	@if FRONTEND= ./deploy/deploy.sh --with-base --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --with-base --dry-run without --frontend to fail fast" >&2; \
	  exit 1; \
	fi
	@if [ -x "$(BASE_DIR)/deploy/deploy.sh" ]; then \
	  ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --with-base --frontend adk-web --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 20, f"expected 20 stacked K8s objects for adk-web, got {len(docs)}"'; \
	  ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --with-base --frontend kagent --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 23, f"expected 23 stacked YAML docs for kagent, got {len(docs)}"'; \
	  ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --with-base --frontend librechat --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 23, f"expected 23 stacked K8s objects for librechat, got {len(docs)}"'; \
	fi
	@$(PYTHON) -c 'import json, pathlib; \
	  sessions=[json.loads(line) for line in pathlib.Path("data/replay_sessions.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]; \
	  assert len(sessions) >= 2 and all(s.get("session_id") and s.get("rounds") for s in sessions), "invalid data/replay_sessions.jsonl"; \
	  data=json.loads(pathlib.Path("bench/results/live_gke_topo2_results.json").read_text(encoding="utf-8")); \
	  assert len(data.get("cells", [])) == 12, "expected 12 benchmark cells"; \
	  print(f"OK: validated data/replay_sessions.jsonl ({len(sessions)} sessions) and live_gke_topo2_results.json (12 cells).")'
	@$(PYTHON) -c 'import pathlib; root=pathlib.Path("."); \
	  exts={".py",".sh",".go"}; names={"Dockerfile","Makefile"}; \
	  files=[p for p in sorted(root.rglob("*")) if p.is_file() and (p.suffix in exts or p.name in names) and "__pycache__" not in p.parts]; \
	  missing=[str(p) for p in files if "SPDX-License-Identifier: Apache-2.0" not in p.read_text(encoding="utf-8", errors="ignore")[:400]]; \
	  assert not missing, f"Missing SPDX Apache-2.0 header: {missing}"; \
	  print(f"OK: {len(files)} source files passed Go race tests, unittest, negative fail-fast, dry-run, JSON, and SPDX Apache-2.0 checks.")'

deploy: ## Deploy Part 1 base stack + Part 2 Go cross-plane services & O1-O4 overlay (requires FRONTEND=adk-web|kagent|librechat)
	./deploy/deploy.sh --base-dir "$(BASE_DIR)" $(if $(strip $(FRONTEND)),--frontend "$(strip $(FRONTEND))",)

deploy-overlay: ## Deploy Part 2 Go cross-plane services & O1-O4 overlay standalone (no FRONTEND required)
	./deploy/deploy.sh --overlay-only

teardown: ## Tear down Part 2 overlay resources (use deploy/deploy.sh --teardown --with-base --frontend <...> for full teardown)
	./deploy/deploy.sh --teardown

benchmark: ## Run live fixed-capacity Topology 2 benchmark inside bench-driver pod (requires live cluster)
	@POD=$$($(KCTL) -n "$(NAMESPACE)" get pod -l app=bench-driver -o jsonpath='{.items[0].metadata.name}'); \
	if [ -z "$${POD}" ]; then \
	  echo "ERROR: no bench-driver pod found in namespace $(NAMESPACE)" >&2; \
	  exit 1; \
	fi; \
	if [ -n "$(strip $(KUBECTL_ATE))" ] && [ -x "$(strip $(KUBECTL_ATE))" ]; then \
	  $(KCTL) -n "$(NAMESPACE)" cp "$(strip $(KUBECTL_ATE))" "$${POD}:/tmp/kubectl-ate"; \
	elif ! $(KCTL) -n "$(NAMESPACE)" exec "$${POD}" -- test -x /tmp/kubectl-ate; then \
	  echo "ERROR: kubectl-ate not found locally (set KUBECTL_ATE=/path/to/kubectl-ate) and missing at /tmp/kubectl-ate inside $${POD}" >&2; \
	  exit 1; \
	fi; \
	$(KCTL) -n "$(NAMESPACE)" cp bench/run_live_gke_topo2_bench.py "$${POD}:/tmp/run_live_gke_topo2_bench.py"; \
	$(KCTL) -n "$(NAMESPACE)" exec "$${POD}" -- \
	  python3 /tmp/run_live_gke_topo2_bench.py \
	  --skip-pubsub-check \
	  $(if $(strip $(VLLM_POD_IPS)),--vllm-ips "$(strip $(VLLM_POD_IPS))",) \
	  --output "$(BENCH_OUTPUT)"

charts: ## Regenerate charts from bench/results/live_gke_topo2_results.json into docs/images/
	$(PYTHON) bench/generate_charts.py
