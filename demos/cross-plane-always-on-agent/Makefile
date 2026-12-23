# SPDX-License-Identifier: Apache-2.0
# ==============================================================================
# Cross-Plane Always-On Agent Optimization Demo (Part 2 Delta Overlay)
# Verification, Live Deployment & Benchmark Makefile
# ==============================================================================

SHELL := /bin/bash
PYTHON ?= python3
UV ?= $(shell command -v uv 2>/dev/null || ([ -x "$(HOME)/.local/bin/uv" ] && echo "$(HOME)/.local/bin/uv"))
BASE_DIR ?= ../always-on-sandboxed-agent
CONTROLLER ?= substrate
AI_GATEWAY ?= none
AI_GATEWAY_NAMESPACE ?= ai-gateway
DEPLOY_AI_GATEWAY ?= false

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
	@echo "  make deploy FRONTEND=adk-web|kagent|librechat [CONTROLLER=substrate|ax] [AI_GATEWAY=none|kong|litellm]"
	@echo "                       Deploy Part 1 ($(BASE_DIR)) + Part 2 overlay"
	@echo "  make deploy-overlay [CONTROLLER=substrate|ax] [AI_GATEWAY=none|kong|litellm]"
	@echo "                       Deploy ONLY Part 2 overlay onto running Part 1 namespace"
	@echo "  make benchmark       Run live fixed-capacity sweep (bench/run_live_gke_capacity_bench.py)"
	@echo "  make teardown [CONTROLLER=substrate|ax] [AI_GATEWAY=none|kong|litellm]"
	@echo "                       Delete Part 2 cross-plane workloads from NAMESPACE"
	@echo "                       (Full teardown: ./deploy/deploy.sh --with-base --frontend <fe> --controller <ctrl> --ai-gateway <gw> --teardown)"
	@echo "  Defaults: BASE_DIR=$(BASE_DIR) CONTROLLER=$(CONTROLLER) AI_GATEWAY=$(AI_GATEWAY) AI_GATEWAY_NAMESPACE=$(AI_GATEWAY_NAMESPACE) DEPLOY_AI_GATEWAY=$(DEPLOY_AI_GATEWAY)"
	@echo "=============================================================================="

verify: ## Run offline Go tests, Python compile, manifest, JSON, and SPDX checks
	@cd router-plugin && go test -race -count=1 ./...
	@$(PYTHON) -m py_compile \
	  actor-shim/cpo_retry_hook.py \
	  actor-shim/sitecustomize.py \
	  actor-shim/test_cpo_retry_hook.py \
	  bench/run_live_gke_capacity_bench.py \
	  bench/run_tracelab_ablation.py \
	  bench/cpo_e2e_bench.py \
	  bench/generate_charts.py \
	  bench/generate_live_gke_charts.py \
	  bench/test_ablation.py
	@bash -n deploy/deploy.sh
	@./deploy/deploy.sh --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 3, f"expected 3 cross-plane K8s objects (single-container xplane), got {len(docs)}"; dep=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="cpo"][0]; ctrs=dep["spec"]["template"]["spec"]["containers"]; cnames=[c["name"] for c in ctrs]; assert cnames == ["xplane"], f"expected single xplane container, got {cnames}"; args=ctrs[0]["args"]; expected=["--actor-backend=ateapi-grpc", "--prewarm-mode=frame1", "--unconditional-suspend", "--in-actor-replay=true", "--infer-url=http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80"]; missing=[a for a in expected if a not in args]; assert not missing, f"missing Phase 2 xplane args: {missing} in {args}"'
	@./deploy/deploy.sh --controller ax --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 3, f"expected 3 cross-plane K8s objects in ax mode, got {len(docs)}"'
	@./deploy/deploy.sh --with-router-predictor --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 5, f"expected 5 cross-plane K8s objects with optional router-predictor-proxy, got {len(docs)}"'
	@if ./deploy/deploy.sh --controller invalid --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --controller invalid --dry-run to fail fast" >&2; \
	  exit 1; \
	fi
	@if ./deploy/deploy.sh --ai-gateway invalid --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --ai-gateway invalid --dry-run to fail fast" >&2; \
	  exit 1; \
	fi
	@if ./deploy/deploy.sh --ai-gateway none --deploy-ai-gateway --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --ai-gateway none --deploy-ai-gateway --dry-run to fail fast" >&2; \
	  exit 1; \
	fi
	@set -euo pipefail; for gw in none kong litellm; do \
	  ./deploy/deploy.sh --ai-gateway "$$gw" --dry-run | $(PYTHON) -c 'import sys, yaml; gw = sys.argv[1]; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 3, f"{gw}: expected 3 K8s objects, got {len(docs)}"; dep=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="cpo"][0]; ctr=dep["spec"]["template"]["spec"]["containers"][0]; env={e["name"]: e.get("value") for e in ctr.get("env", [])}; args=ctr["args"]; expected_url={"none":"http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80","kong":"http://kong-gateway-proxy.ai-gateway.svc.cluster.local:80","litellm":"http://litellm.ai-gateway.svc.cluster.local:4000"}[gw]; assert env.get("AI_GATEWAY") == gw, f"{gw}: unexpected env {env}"; assert f"--infer-url={expected_url}" in args, f"{gw}: expected --infer-url={expected_url} in {args}"' "$$gw"; \
	  ./deploy/deploy.sh --ai-gateway "$$gw" --with-router-predictor --dry-run | $(PYTHON) -c 'import sys, yaml; gw = sys.argv[1]; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 5, f"{gw}/predictor: expected 5 K8s objects, got {len(docs)}"; cpo=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="cpo"][0]; pred=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="router-predictor-proxy"][0]; assert "--infer-url=http://router-predictor-proxy:8086" in cpo["spec"]["template"]["spec"]["containers"][0]["args"]; penv={e["name"]: e.get("value") for e in pred["spec"]["template"]["spec"]["containers"][0]["env"]}; expected_url={"none":"http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80","kong":"http://kong-gateway-proxy.ai-gateway.svc.cluster.local:80","litellm":"http://litellm.ai-gateway.svc.cluster.local:4000"}[gw]; assert penv.get("AI_GATEWAY") == gw and penv.get("UPSTREAM_URL") == expected_url, f"{gw}/predictor: unexpected env {penv}"' "$$gw"; \
	done
	@AI_GATEWAY_API_KEY=test-key ./deploy/deploy.sh --ai-gateway kong --deploy-ai-gateway --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; names={(d.get("kind"), d.get("metadata",{}).get("name")) for d in docs if isinstance(d, dict)}; assert ("Gateway","kong") in names and ("Deployment","cpo") in names, f"missing kong+cpo objects: {names}"'
	@./deploy/deploy.sh --ai-gateway litellm --deploy-ai-gateway --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; names={(d.get("kind"), d.get("metadata",{}).get("name")) for d in docs if isinstance(d, dict)}; assert ("StatefulSet","postgres") in names and ("Deployment","redis") in names and ("Deployment","cpo") in names, f"missing litellm+cpo objects: {names}"'
	@if FRONTEND= ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --with-base --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --with-base --dry-run without --frontend to fail fast" >&2; \
	  exit 1; \
	fi
	@if ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --frontend adk-web --controller invalid --with-base --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --with-base --controller invalid --dry-run to fail fast" >&2; \
	  exit 1; \
	fi
	@if ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --frontend adk-web --ai-gateway invalid --with-base --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --with-base --ai-gateway invalid --dry-run to fail fast" >&2; \
	  exit 1; \
	fi
	@$(PYTHON) -c 'import pathlib, yaml; gw = yaml.safe_load(pathlib.Path("deploy/ax/gateway-cpo-egress.yaml.tmpl").read_text(encoding="utf-8").replace("$${INTERACTIVE_ATESPACE}", "agent-hermes-interactive").replace("$${NAMESPACE}", "llm-d-agent-substrate")); assert gw["apiVersion"] == "ax.io/v1alpha1" and gw["kind"] == "Gateway" and gw["metadata"]["name"] == "cpo-egress", f"bad gateway: {gw}"; eg = gw["spec"]["egress"][0]["http"]; assert eg["hostnames"] == ["cpo.llm-d-agent-substrate.svc.cluster.local"] and eg["ports"]["numbers"] == [8085], f"bad egress: {eg}"'
	@set -euo pipefail; for pair in hermes:hermes-ax opencode:opencode-ax; do \
	  wl="$${pair%%:*}"; tpl="$${pair#*:}"; \
	  $(PYTHON) -c 'import pathlib, sys, yaml; wl, tpl = sys.argv[1], sys.argv[2]; rendered = pathlib.Path("deploy/ax/actor-template-cpo-ax.yaml.tmpl").read_text(encoding="utf-8").replace("$${INTERACTIVE_ATESPACE}", "agent-hermes-interactive").replace("$${ACTOR_TEMPLATE}", tpl).replace("$${HARNESS_WORKLOAD}", wl).replace("$${ACTOR_IMAGE}", f"example.com/{wl}@sha256:0000").replace("$${ACTOR_API_KEY}", "test-key").replace("$${AI_GATEWAY_API_KEY}", "gw-test-key").replace("$${NAMESPACE}", "llm-d-agent-substrate").replace("$${MODEL_NAME}", "Qwen/Qwen3-32B").replace("$${AX_RUNNER_VOLUME_IMAGE}", "example.com/ax-runner@sha256:0000").replace("$${CPO_SHIM_VOLUME_IMAGE}", "example.com/cpo-shim@sha256:0000"); assert "$${" not in rendered, f"unresolved vars in actor-template-cpo-ax for {tpl}"; doc = yaml.safe_load(rendered); assert doc["metadata"]["name"] == tpl and doc["workerSelector"]["matchLabels"]["workload"] == wl; c = doc["containers"][0]; assert c["command"] == ["/opt/ax/ax-runner"]; env = {e["name"]: e["value"] for e in c["env"]}; assert env["MODEL_BASE_URL"] == "http://cpo.llm-d-agent-substrate.svc.cluster.local:8085/v1" and env["OPENAI_API_KEY"] == "gw-test-key" and env["AI_GATEWAY_API_KEY"] == "gw-test-key" and env["CPO_RETRY_ENABLED"] == "true" and env["PYTHONPATH"] == "/opt/cpo-shim"; mounts = {m["name"]: m["mountPath"] for m in c["volumeMounts"]}; assert mounts.get("ax-runner") == "/opt/ax" and mounts.get("cpo-shim") == "/opt/cpo-shim"' "$$wl" "$$tpl"; \
	done
	@echo "OK: validated Part 2 AX Gateway (cpo-egress) and symmetric ActorTemplates (hermes-ax, opencode-ax)."
	@set -euo pipefail; if [ -x "$(BASE_DIR)/deploy/deploy.sh" ]; then \
	  for gw in none kong litellm; do \
	    for ctrl in substrate ax; do \
	      for fe in adk-web kagent librechat; do \
	        ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --frontend "$$fe" --controller "$$ctrl" --ai-gateway "$$gw" --with-base --dry-run | $(PYTHON) -c 'import sys, yaml; gw, ctrl, fe = sys.argv[1], sys.argv[2], sys.argv[3]; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) >= 9, f"expected >=9 stacked YAML docs for {gw}/{fe}/{ctrl}, got {len(docs)}"; names={(d.get("kind"), d.get("metadata",{}).get("name")) for d in docs}; assert ("Deployment","cpo") in names and ("Deployment","session-router") in names, f"missing deployments for {gw}/{fe}/{ctrl}: {names}"; assert ("Deployment","router-predictor-proxy") not in names, f"unexpected default router-predictor-proxy for {gw}/{fe}/{ctrl}"; cpo=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="cpo"][0]; expected_url={"none":"http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80","kong":"http://kong-gateway-proxy.ai-gateway.svc.cluster.local:80","litellm":"http://litellm.ai-gateway.svc.cluster.local:4000"}[gw]; assert f"--infer-url={expected_url}" in cpo["spec"]["template"]["spec"]["containers"][0]["args"], f"{gw}/{ctrl}/{fe}: cpo missing --infer-url={expected_url}"; sr=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="session-router"][0]; env={e["name"]: e.get("value") for e in sr["spec"]["template"]["spec"]["containers"][0]["env"]}; assert env["CONTROLLER"] == ctrl, f"expected CONTROLLER={ctrl}, got {env}"; assert ("MODEL_BASE_URL" not in env) or (env["MODEL_BASE_URL"] == "http://cpo.llm-d-agent-substrate.svc.cluster.local:8085/v1"), f"expected session-router MODEL_BASE_URL pinned to cpo:8085/v1, got {env}"; assert ("AI_GATEWAY" not in env) or (env["AI_GATEWAY"] == gw), f"expected session-router AI_GATEWAY={gw}, got {env}"; assert (ctrl != "ax") or (env["AX_GATEWAY_NAME"] == "cpo-egress" and env["ACTOR_PORT"] == "8080" and env["ACTOR_TEMPLATE"] == "hermes-ax" and env["ACTOR_TEMPLATES"] == "hermes-ax,opencode-ax"), f"unexpected ax session-router env: {env}"; assert (ctrl != "substrate") or (env["ACTOR_PORT"] == "80" and env["ACTOR_TEMPLATE"] == "hermes"), f"unexpected substrate session-router env: {env}"; assert (not (ctrl == "ax" and fe == "adk-web")) or ({e["name"]: e.get("value") for e in [d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="adk-web"][0]["spec"]["template"]["spec"]["containers"][0]["env"]}["ACTOR_MODEL"] == "hermes-ax"), "expected adk-web ACTOR_MODEL=hermes-ax"' "$$gw" "$$ctrl" "$$fe"; \
	      done; \
	    done; \
	  done; \
	  ACTOR_TEMPLATE=opencode-ax ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --frontend adk-web --controller ax --with-base --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; sr=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="session-router"][0]; env={e["name"]: e.get("value") for e in sr["spec"]["template"]["spec"]["containers"][0]["env"]}; assert env["CONTROLLER"] == "ax" and env["AX_GATEWAY_NAME"] == "cpo-egress" and env["ACTOR_TEMPLATE"] == "opencode-ax"; adk=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="adk-web"][0]; adk_env={e["name"]: e.get("value") for e in adk["spec"]["template"]["spec"]["containers"][0]["env"]}; assert adk_env["ACTOR_MODEL"] == "opencode-ax"'; \
	  echo "OK: verified stacked --with-base --dry-run across ai-gateway (none/kong/litellm), substrate & ax controllers, all 3 frontends (adk-web, kagent, librechat), and symmetric opencode-ax override."; \
	else \
	  echo "INFO: Part 1 base not found at $(BASE_DIR); standalone Part 2 --dry-run validated across ai-gateway (none/kong/litellm)." ; \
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
	@set -e; \
	if $(PYTHON) -c "import aiohttp, httpx, pytest" >/dev/null 2>&1; then \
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

deploy: ## Deploy Part 1 base (requires FRONTEND=adk-web|kagent|librechat; optional CONTROLLER=substrate|ax, AI_GATEWAY=none|kong|litellm) + Part 2 overlay
	CONTROLLER="$(CONTROLLER)" AI_GATEWAY="$(AI_GATEWAY)" AI_GATEWAY_NAMESPACE="$(AI_GATEWAY_NAMESPACE)" DEPLOY_AI_GATEWAY="$(DEPLOY_AI_GATEWAY)" ./deploy/deploy.sh --base-dir "$(BASE_DIR)" --frontend "$(FRONTEND)" --controller "$(CONTROLLER)" --ai-gateway "$(AI_GATEWAY)" --ai-gateway-namespace "$(AI_GATEWAY_NAMESPACE)" $(if $(filter true,$(DEPLOY_AI_GATEWAY)),--deploy-ai-gateway,)

deploy-overlay: ## Deploy ONLY Part 2 cross-plane overlay onto a running Part 1 namespace (optional CONTROLLER=substrate|ax, AI_GATEWAY=none|kong|litellm)
	CONTROLLER="$(CONTROLLER)" AI_GATEWAY="$(AI_GATEWAY)" AI_GATEWAY_NAMESPACE="$(AI_GATEWAY_NAMESPACE)" DEPLOY_AI_GATEWAY="$(DEPLOY_AI_GATEWAY)" ./deploy/deploy.sh --overlay-only --controller "$(CONTROLLER)" --ai-gateway "$(AI_GATEWAY)" --ai-gateway-namespace "$(AI_GATEWAY_NAMESPACE)" $(if $(filter true,$(DEPLOY_AI_GATEWAY)),--deploy-ai-gateway,)

teardown: ## Remove Part 2 cross-plane workloads from NAMESPACE (overlay only; optional DEPLOY_AI_GATEWAY=true)
	CONTROLLER="$(CONTROLLER)" AI_GATEWAY="$(AI_GATEWAY)" AI_GATEWAY_NAMESPACE="$(AI_GATEWAY_NAMESPACE)" DEPLOY_AI_GATEWAY="$(DEPLOY_AI_GATEWAY)" ./deploy/deploy.sh --teardown --controller "$(CONTROLLER)" --ai-gateway "$(AI_GATEWAY)" --ai-gateway-namespace "$(AI_GATEWAY_NAMESPACE)" $(if $(filter true,$(DEPLOY_AI_GATEWAY)),--deploy-ai-gateway,)

benchmark: ## Run live fixed-capacity concurrent-session benchmark (requires live cluster)
	$(PYTHON) bench/run_live_gke_capacity_bench.py
