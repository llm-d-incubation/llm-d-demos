# Disaggregated Coding Agent (Topology 2)

> **Status:** Experimental | **Capabilities:** `session-aware-routing`, `precise-prefix-cache-routing`, `agentic-api`, `pod-snapshot` | **Modes:** Live Cluster (Reference Environment)

A purely declarative **Topology 2 (disaggregated split-plane)** coding agent demo with **zero custom Go services**. Unmodified local CLI harnesses (**Codex CLI**, **OpenCode**) and cloud multi-user frontends (**`google/adk-web`**, **`kagent`**, and **LibreChat**) point their OpenAI-compatible inference directly at upstream **`llm-d` EPP** (`http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80/v1`) and their tool plane directly at upstream **[`agent-substrate/env`](https://github.com/agent-substrate/env) (`ate-env`)** native Streamable HTTP MCP (`POST /v1alpha/envs/{id}/mcp`).

## Overview

- **What it demonstrates:**
  - **Decoupled Brain and Hands with Zero Custom Gateways:** Moving the agent harness outside the gVisor container eliminates outbound TCP socket drops during checkpoint/restore and decouples GPU inference scaling from sandbox compute using only upstream `llm-d` + `ate-env` primitives.
  - **Native `ate-env` Streamable HTTP MCP (`POST /v1alpha/envs/{id}/mcp`):** `ate-env-api` (default service `http://ate-env-api.ate-env.svc.cluster.local:7777`) exposes `shell`, `read_file`, and `write_file` directly over Streamable HTTP MCP backed by isolated Agent Substrate gVisor actors (`ate-env-guest`).
  - **Stage 1 - Local CLI harness (`local-harness/`):** Unmodified local Codex CLI (`codex-config.toml`) or OpenCode (`opencode.json`) connects via `kubectl port-forward` directly to `agent-substrate-epp` (`http://127.0.0.1:18080/v1`) and `ate-env-api` (`http://127.0.0.1:18081/v1alpha/envs/topo2-sandbox/mcp`), sharing `TOPO2_API_KEY`.
  - **Stage 2 - Cloud multi-user frontends (`deploy/`, `frontends/`):** Select one explicitly via `--frontend <adk-web|kagent|librechat>` (no default):
    - **Google ADK Web (Apache-2.0):** Native ADK `LlmAgent` (`frontends/adk-web/topo2_agent/agent.py`) calling `llm-d` EPP via `LiteLlm` and attaching `MCPToolset` (`StreamableHTTPConnectionParams`) directly to `${ATE_ENV_URL}/v1alpha/envs/${ENV_ID}/mcp`.
    - **kagent (CNCF Sandbox, Apache-2.0):** Shared Helm base (`../../shared/frontends/kagent/values-base.yaml`) + `frontends/kagent/values.yaml` provider overlay, plus declarative `ModelConfig`, `RemoteMCPServer`, and `Agent` CR (`frontends/kagent/kagent-topo2-agent.yaml`).
    - **LibreChat (MIT):** Shared MongoDB + LibreChat base (`../../shared/frontends/librechat/base.yaml`) + `frontends/librechat/librechat-config.yaml` (`ConfigMap`) pointing custom OpenAI inference to `${EPP_URL}/v1` (`X-Session-Id: {{LIBRECHAT_BODY_CONVERSATIONID}}`) and native `mcpServers` (`type: streamable-http` -> `${ATE_ENV_URL}/v1alpha/envs/${ENV_ID}/mcp`).
- **Upstream guides & repos:**
  - [Shared Upstream Prerequisites](../../shared/docs/upstream-prerequisites.md)
  - [Agent Substrate (`llm-d`)](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate) ([modelserver](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver), [router](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router), [manifests](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/manifests))
  - [Agent Substrate Core (`agent-substrate/substrate`)](https://github.com/agent-substrate/substrate) & [GKE Substrate (`ai-on-gke/substrate-gke`)](https://github.com/ai-on-gke/substrate-gke)
  - [Agent Substrate Environment (`agent-substrate/env`)](https://github.com/agent-substrate/env)
  - [Precise Prefix Cache Routing](https://github.com/llm-d/llm-d/tree/main/guides/precise-prefix-cache-routing) & [Optimized Baseline](https://github.com/llm-d/llm-d/tree/main/guides/optimized-baseline)

## Repository Structure

| Path | Role | Scope |
| :--- | :--- | :--- |
| `Makefile`, `demo.yaml`, `OWNERS`, `README.md` | Demo catalog metadata, offline verification targets, and deployment guide | Demo metadata |
| `deploy/00-namespace.yaml` | Creates `${NAMESPACE}` with `ate.dev/api-access: "true"` (uses upstream `ate-env` WorkerPool) | Part 1 base |
| `deploy/deploy.sh` | Declarative deploy, dry-run, and teardown script requiring explicit `--frontend` | Part 1 base |
| `frontends/adk-web/` | `Dockerfile`, `topo2_agent/agent.py`, and `adk-web.yaml` for `google/adk-web` | Frontend (adk-web) |
| `frontends/kagent/` | Minimal `values.yaml` provider overlay and declarative `ModelConfig`/`RemoteMCPServer`/`Agent` CRs | Frontend (kagent) |
| `frontends/librechat/librechat-config.yaml` | `ConfigMap` (`librechat.yaml`) layered onto shared MongoDB + LibreChat manifests | Frontend (librechat) |
| `local-harness/` | Symmetric `codex-config.toml` and `opencode.json` (`TOPO2_API_KEY`) + quickstart | Local harness |
| `docs/images/` | Live E2E frontend screenshots (`adk-web`, `kagent`, `librechat`) | Benchmarks & docs |
| `../../shared/deploy/lib.sh` | Shared `require_frontend`, `normalize_image_registry`, `render_template`, and kagent Helm helpers | Shared (`../../shared/`) |
| `../../shared/frontends/kagent/values-base.yaml` | Shared kagent `v0.10.7` Helm values (RBAC, Postgres, stock cluster agents disabled) | Shared (`../../shared/`) |
| `../../shared/frontends/librechat/base.yaml` | Shared MongoDB PVC/Deployment/Service and LibreChat Deployment/Service manifests | Shared (`../../shared/`) |
| `../../shared/docs/upstream-prerequisites.md` | Canonical upstream `llm-d`, `substrate`, `substrate-gke`, and `ate-env` setup guide | Shared (`../../shared/`) |

### Live Multi-Frontend Screenshots

| Google ADK Web | kagent (A2A) | LibreChat |
| :---: | :---: | :---: |
| ![ADK Web E2E](docs/images/e2e_topo2_adk_web.png) | ![kagent E2E](docs/images/e2e_topo2_kagent.png) | ![LibreChat E2E](docs/images/e2e_topo2_librechat.png) |

## Live Cluster Deployment & Reference Environment

| Field | Reference Environment |
| :--- | :--- |
| Platform | GKE 1.32+ with Agent Substrate (`ate-env`, `ate-api`, `atenet-router`, gVisor `runsc`) |
| Accelerators | NVIDIA A100-SXM4-40GB GPUs |
| Serving Engine | `vLLM` behind `llm-d-router` |
| Model | `Qwen/Qwen3-32B` |

### Prerequisites

1. Follow [`../../shared/docs/upstream-prerequisites.md`](../../shared/docs/upstream-prerequisites.md) to deploy the upstream `llm-d` `agent-substrate` inference stack (`guides/agent-substrate/modelserver` and `guides/agent-substrate/router` exposing `http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80/v1`, matching `deploy/deploy.sh`'s `EPP_URL`) and Agent Substrate (`agent-substrate/substrate` + `ai-on-gke/substrate-gke`).
2. Install [`agent-substrate/env`](https://github.com/agent-substrate/env#quickstart) (`ate-env-api` in `ate-env` on port `7777` with its `ate-env` WorkerPool), then create the sandbox environment for this demo:
   ```bash
   kubectl -n ate-env port-forward svc/ate-env-api 7777:7777 &
   ate-env create "${ENV_ID:-topo2-sandbox}"
   ```
3. Export required environment variables (no hardcoded registries or personal namespaces):
   ```bash
   export IMAGE_REGISTRY="your-registry.example.com/your-project/llmd-demos"
   export NAMESPACE="topo2-agent"
   export ENV_ID="topo2-sandbox"
   # Optional when deploying FRONTEND=kagent on a cluster with an existing kagent release:
   # export KAGENT_NAMESPACE="kagent-topo2"
   ```
   `KAGENT_NAMESPACE` defaults to `kagent`; override it when an existing `kagent` Helm release is already installed on the cluster (see [`../../shared/docs/upstream-prerequisites.md`](../../shared/docs/upstream-prerequisites.md)).
4. If deploying LibreChat (`FRONTEND=librechat`), create `librechat-secrets` in `${NAMESPACE}`:
   ```bash
   kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -
   kubectl -n "${NAMESPACE}" create secret generic librechat-secrets \
     --from-literal=CREDS_KEY="$(openssl rand -hex 32)" \
     --from-literal=CREDS_IV="$(openssl rand -hex 16)" \
     --from-literal=JWT_SECRET="$(openssl rand -hex 32)" \
     --from-literal=JWT_REFRESH_SECRET="$(openssl rand -hex 32)"
   ```

### Deploy Stage 2 Cloud Frontends

```bash
# Preview rendered manifests offline for all 3 frontends
./demos/disaggregated-coding-agent/deploy/deploy.sh --frontend adk-web --dry-run
./demos/disaggregated-coding-agent/deploy/deploy.sh --frontend kagent --dry-run
./demos/disaggregated-coding-agent/deploy/deploy.sh --frontend librechat --dry-run

# Deploy one frontend explicitly (no default)
make -C demos/disaggregated-coding-agent deploy FRONTEND=adk-web
# kubectl -n "${NAMESPACE}" port-forward svc/topo2-adk-web 8000:8000

make -C demos/disaggregated-coding-agent deploy FRONTEND=kagent
# kubectl -n "${KAGENT_NAMESPACE:-kagent}" port-forward svc/kagent-ui 8082:8080

make -C demos/disaggregated-coding-agent deploy FRONTEND=librechat
# kubectl -n "${NAMESPACE}" port-forward svc/librechat 3080:3080
# Register an account on first launch, then select Topology 2 Agent -> Qwen/Qwen3-32B
```

### Run Stage 1 Local CLI Harness

Point local `Codex CLI` (`local-harness/codex-config.toml`) or `OpenCode` (`local-harness/opencode.json`) at port-forwarded `agent-substrate-epp` (`127.0.0.1:18080`) and `ate-env-api` (`127.0.0.1:18081`):

```bash
kubectl -n llm-d-agent-substrate port-forward --address 127.0.0.1 svc/agent-substrate-epp 18080:80 &
kubectl -n ate-env port-forward --address 127.0.0.1 svc/ate-env-api 18081:7777 &
# See local-harness/README.md for Codex CLI and OpenCode launch commands
```

## Architecture

```text
Stage 1 (Local CLI):  Codex CLI / OpenCode (native OpenAI + native remote MCP)
Stage 2 (Cloud UIs):  google/adk-web | kagent | LibreChat (MIT)
                       /                                      \
                      v                                        v
      agent-substrate-epp (:80/v1)                  ate-env-api (:7777)
                  |                                  POST /v1alpha/envs/{id}/mcp
                  v                                            |
                vLLM                                           v
                                               atenet-router -> gVisor actor (ate-env-guest)
```

Part 2 (`demos/cross-plane-disaggregated-agent/`) adds the custom Go cross-plane optimization services (`infer-gateway`, `tool-executor`, `exec-actor`, `xplane`), its own fixed-capacity 4-slot `topo2-gvisor-pool`, and live GKE benchmarks for `O1`-`O4` (`O1` mid-LLM actor suspend, `O2` Frame-1 pre-warming, `O3` stateless tool pod routing, `O4` proactive KV prefetch).

## Cleanup

```bash
make -C demos/disaggregated-coding-agent teardown FRONTEND=adk-web
make -C demos/disaggregated-coding-agent teardown FRONTEND=kagent
make -C demos/disaggregated-coding-agent teardown FRONTEND=librechat
```
