# SPDX-License-Identifier: Apache-2.0
# ==============================================================================
# Cloud-Hosted Always-On Sandboxed Agent Demo (Part 1)
# Live Kubernetes Deployment & Verification Makefile
# ==============================================================================

SHELL := /bin/bash
PYTHON ?= python3
UV ?= $(shell command -v uv 2>/dev/null || ([ -x "$(HOME)/.local/bin/uv" ] && echo "$(HOME)/.local/bin/uv"))
CONTROLLER ?= substrate
AI_GATEWAY ?= none
AI_GATEWAY_NAMESPACE ?= ai-gateway
DEPLOY_AI_GATEWAY ?= false
INTERACTIVE_ATESPACE ?= agent-hermes-interactive
ACTOR_TEMPLATE ?= $(if $(filter ax,$(CONTROLLER)),hermes-ax,hermes)
LOCAL_PORT ?= 8080

.PHONY: help verify deploy teardown port-forward

help: ## Show available commands for this demo
	@echo "=============================================================================="
	@echo "  Cloud-Hosted Always-On Sandboxed Agent Demo (llm-d)"
	@echo "=============================================================================="
	@echo ""
	@echo "Verification:"
	@echo "  make verify     Run offline syntax, manifest, license, and unit-test checks"
	@echo ""
	@echo "Live Cluster Deployment (Kubernetes + Agent Substrate + llm-d):"
	@echo "  make deploy FRONTEND=adk-web|kagent|librechat [CONTROLLER=substrate|ax] [AI_GATEWAY=none|kong|litellm]"
	@echo "  make port-forward FRONTEND=adk-web|kagent|librechat [LOCAL_PORT=8080]"
	@echo "  make teardown FRONTEND=adk-web|kagent|librechat [CONTROLLER=substrate|ax] [AI_GATEWAY=none|kong|litellm]"
	@echo "  Defaults: CONTROLLER=$(CONTROLLER) AI_GATEWAY=$(AI_GATEWAY) AI_GATEWAY_NAMESPACE=$(AI_GATEWAY_NAMESPACE) DEPLOY_AI_GATEWAY=$(DEPLOY_AI_GATEWAY) INTERACTIVE_ATESPACE=$(INTERACTIVE_ATESPACE) ACTOR_TEMPLATE=$(ACTOR_TEMPLATE) LOCAL_PORT=$(LOCAL_PORT)"
	@echo "=============================================================================="

verify: ## Run offline syntax, manifest, license, and unit-test checks
	@$(PYTHON) -m py_compile \
	  session-router/server.py \
	  session-router/substrate_controller.py \
	  session-router/ax_controller.py \
	  session-router/test_server.py \
	  frontends/adk-web/always_on_agent/__init__.py \
	  frontends/adk-web/always_on_agent/agent.py \
	  frontends/kagent/a2a_bridge.py
	@bash -n deploy/deploy.sh
	@if FRONTEND= ./deploy/deploy.sh --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --dry-run without --frontend to fail fast" >&2; \
	  exit 1; \
	fi
	@if ./deploy/deploy.sh --frontend invalid --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --dry-run with invalid --frontend to fail fast" >&2; \
	  exit 1; \
	fi
	@if ./deploy/deploy.sh --frontend librechat --controller invalid --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --dry-run with invalid --controller to fail fast" >&2; \
	  exit 1; \
	fi
	@if ./deploy/deploy.sh --frontend adk-web --ai-gateway invalid --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --dry-run with invalid --ai-gateway to fail fast" >&2; \
	  exit 1; \
	fi
	@if ./deploy/deploy.sh --frontend adk-web --ai-gateway none --deploy-ai-gateway --dry-run >/dev/null 2>&1; then \
	  echo "ERROR: expected deploy/deploy.sh --dry-run with --deploy-ai-gateway and --ai-gateway none to fail fast" >&2; \
	  exit 1; \
	fi
	@for gw in none kong litellm; do \
	  for ctrl in substrate ax; do \
	    for fe in adk-web kagent librechat; do \
	      ./deploy/deploy.sh --frontend "$$fe" --controller "$$ctrl" --ai-gateway "$$gw" --dry-run | $(PYTHON) -c 'import sys, yaml; gw, ctrl, fe = sys.argv[1], sys.argv[2], sys.argv[3]; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; expected_count={"adk-web":6,"kagent":7,"librechat":9}[fe]; assert len(docs)==expected_count, f"{gw}/{ctrl}/{fe}: expected {expected_count}, got {len(docs)}"; dep=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="session-router"][0]; env={e["name"]: e.get("value") for e in dep["spec"]["template"]["spec"]["containers"][0]["env"]}; expected_url={"none":"http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80/v1","kong":"http://kong-gateway-proxy.ai-gateway.svc.cluster.local:80/v1","litellm":"http://litellm.ai-gateway.svc.cluster.local:4000/v1"}[gw]; expected_ax_gw="llmd-egress" if gw=="none" else "ai-gateway-egress"; assert env["AI_GATEWAY"]==gw, env; assert env["MODEL_BASE_URL"]==expected_url, env; assert env["AX_GATEWAY_NAME"]==expected_ax_gw, env' "$$gw" "$$ctrl" "$$fe"; \
	    done; \
	  done; \
	done
	@./deploy/deploy.sh --frontend adk-web --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; names={(d.get("kind"), d.get("metadata",{}).get("name")) for d in docs}; assert len(docs) == 6, f"expected 6 K8s objects for adk-web, got {len(docs)}"; assert ("Deployment","session-router") in names and ("ServiceAccount","adk-web") in names and ("Deployment","adk-web") in names, f"missing expected adk-web objects: {names}"; assert not any("librechat" in (n or "") or "mongodb" in (n or "") for _, n in names), f"unexpected librechat/mongodb objects: {names}"'
	@./deploy/deploy.sh --frontend kagent --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; names={(d.get("kind"), d.get("metadata",{}).get("name")) for d in docs}; assert len(docs) == 7, f"expected 7 YAML docs for kagent, got {len(docs)}"; assert ("Deployment","session-router") in names and ("ConfigMap","session-router-a2a-bridge") in names and ("Agent","always-on-agent") in names, f"missing expected kagent objects: {names}"; assert not any("librechat" in (n or "") or "mongodb" in (n or "") for _, n in names), f"unexpected librechat/mongodb objects: {names}"'
	@./deploy/deploy.sh --frontend librechat --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; names={(d.get("kind"), d.get("metadata",{}).get("name")) for d in docs}; assert len(docs) == 9, f"expected 9 K8s objects for librechat, got {len(docs)}"; assert ("Deployment","session-router") in names and ("ConfigMap","librechat-config") in names and ("Deployment","librechat") in names and ("Deployment","mongodb") in names, f"unexpected librechat objects: {names}"'
	@./deploy/deploy.sh --frontend adk-web --controller ax --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 6; dep=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="session-router"][0]; env={e["name"]: e["value"] for e in dep["spec"]["template"]["spec"]["containers"][0]["env"]}; assert env["CONTROLLER"] == "ax"; adk=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="adk-web"][0]; adk_env={e["name"]: e["value"] for e in adk["spec"]["template"]["spec"]["containers"][0]["env"]}; assert adk_env["ACTOR_MODEL"] == "hermes-ax"'
	@./deploy/deploy.sh --frontend kagent --controller ax --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 7; dep=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="session-router"][0]; env={e["name"]: e["value"] for e in dep["spec"]["template"]["spec"]["containers"][0]["env"]}; assert env["CONTROLLER"] == "ax"'
	@./deploy/deploy.sh --frontend librechat --controller ax --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; assert len(docs) == 9; dep=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="session-router"][0]; env={e["name"]: e.get("value") for e in dep["spec"]["template"]["spec"]["containers"][0]["env"]}; assert env["CONTROLLER"] == "ax" and env["ACTOR_PORT"] == "8080"; lc=[d for d in docs if d.get("kind")=="Deployment" and d.get("metadata",{}).get("name")=="librechat"][0]; lc_env={e["name"]: e.get("value") for e in lc["spec"]["template"]["spec"]["containers"][0]["env"]}; assert lc_env["DOMAIN_CLIENT"] == "http://localhost:8080"'
	@SKIP_ROUTER=true ./deploy/deploy.sh --frontend adk-web --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; names={(d.get("kind"), d.get("metadata",{}).get("name")) for d in docs}; assert len(docs) == 3, f"expected 3 K8s objects for adk-web with SKIP_ROUTER=true, got {len(docs)}"; assert ("Deployment","adk-web") in names and not any(n == "session-router" for _, n in names), f"unexpected objects with SKIP_ROUTER=true: {names}"'
	@SKIP_ROUTER=true ./deploy/deploy.sh --frontend kagent --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; names={(d.get("kind"), d.get("metadata",{}).get("name")) for d in docs}; assert len(docs) == 4, f"expected 4 YAML docs for kagent with SKIP_ROUTER=true, got {len(docs)}"; assert ("Agent","always-on-agent") in names and not any(n == "session-router" for _, n in names), f"unexpected objects with SKIP_ROUTER=true: {names}"'
	@SKIP_ROUTER=true ./deploy/deploy.sh --frontend librechat --dry-run | $(PYTHON) -c 'import sys, yaml; docs=[d for d in yaml.safe_load_all(sys.stdin) if d]; names={(d.get("kind"), d.get("metadata",{}).get("name")) for d in docs}; assert len(docs) == 6, f"expected 6 K8s objects for librechat with SKIP_ROUTER=true, got {len(docs)}"; assert ("Deployment","librechat") in names and not any(n == "session-router" for _, n in names), f"unexpected objects with SKIP_ROUTER=true: {names}"'
	@$(PYTHON) -c 'import pathlib, re, yaml; ax_tmpls=["deploy/session-router.yaml","deploy/ax/gateway.yaml.tmpl","deploy/ax/gateway-ai-gateway-egress.yaml.tmpl","deploy/ax/actor-template-ax.yaml.tmpl","deploy/ax/workerpool-ax.yaml.tmpl"]; [list(yaml.safe_load_all(re.sub(r"\$$\{[A-Z0-9_]+\}", "80", pathlib.Path(p).read_text(encoding="utf-8")))) for p in ax_tmpls]'
	@$(PYTHON) -c 'import json, pathlib; data=json.loads(pathlib.Path("deploy/grafana-always-on-agent-dashboard.json").read_text(encoding="utf-8")); assert data.get("panels"), "dashboard missing panels"'
	@$(PYTHON) -c 'import pathlib; root=pathlib.Path("."); \
	  exts={".py",".sh"}; names={"Dockerfile","Makefile"}; \
	  files=[p for p in sorted(root.rglob("*")) if p.is_file() and (p.suffix in exts or p.name in names) and "__pycache__" not in p.parts]; \
	  missing=[str(p) for p in files if "SPDX-License-Identifier: Apache-2.0" not in p.read_text(encoding="utf-8", errors="ignore")[:400]]; \
	  assert not missing, f"Missing SPDX Apache-2.0 header: {missing}"; \
	  print(f"OK: {len(files)} source files passed syntax, manifest, and SPDX Apache-2.0 checks.")'
	@if $(PYTHON) -c "import aiohttp, pytest" >/dev/null 2>&1; then \
	  $(PYTHON) -m pytest -q session-router/test_server.py; \
	elif [ -n "$(UV)" ]; then \
	  $(UV) run --with-requirements session-router/requirements.txt pytest -q session-router/test_server.py; \
	else \
	  echo "ERROR: pytest and aiohttp are required for 'make verify' (install them in $(PYTHON) or install uv)." >&2; \
	  exit 1; \
	fi

deploy: ## Deploy stack (requires FRONTEND=adk-web|kagent|librechat; optional CONTROLLER=substrate|ax, AI_GATEWAY=none|kong|litellm)
	CONTROLLER="$(CONTROLLER)" AI_GATEWAY="$(AI_GATEWAY)" AI_GATEWAY_NAMESPACE="$(AI_GATEWAY_NAMESPACE)" DEPLOY_AI_GATEWAY="$(DEPLOY_AI_GATEWAY)" INTERACTIVE_ATESPACE="$(INTERACTIVE_ATESPACE)" ACTOR_TEMPLATE="$(ACTOR_TEMPLATE)" LOCAL_PORT="$(LOCAL_PORT)" ./deploy/deploy.sh --frontend "$(FRONTEND)" --controller "$(CONTROLLER)" --ai-gateway "$(AI_GATEWAY)" --ai-gateway-namespace "$(AI_GATEWAY_NAMESPACE)" $(if $(filter true,$(DEPLOY_AI_GATEWAY)),--deploy-ai-gateway,)

port-forward: ## Port-forward selected frontend to LOCAL_PORT (default: 8080)
	LOCAL_PORT="$(LOCAL_PORT)" ./deploy/deploy.sh --frontend "$(FRONTEND)" --port-forward

teardown: ## Tear down deployed workloads (requires FRONTEND=adk-web|kagent|librechat; optional CONTROLLER=substrate|ax, AI_GATEWAY=none|kong|litellm)
	CONTROLLER="$(CONTROLLER)" AI_GATEWAY="$(AI_GATEWAY)" AI_GATEWAY_NAMESPACE="$(AI_GATEWAY_NAMESPACE)" DEPLOY_AI_GATEWAY="$(DEPLOY_AI_GATEWAY)" INTERACTIVE_ATESPACE="$(INTERACTIVE_ATESPACE)" ACTOR_TEMPLATE="$(ACTOR_TEMPLATE)" ./deploy/deploy.sh --frontend "$(FRONTEND)" --controller "$(CONTROLLER)" --ai-gateway "$(AI_GATEWAY)" --ai-gateway-namespace "$(AI_GATEWAY_NAMESPACE)" $(if $(filter true,$(DEPLOY_AI_GATEWAY)),--deploy-ai-gateway,) --teardown
