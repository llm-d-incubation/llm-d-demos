# Cloud-Hosted Always-On Sandboxed Agent

> **Status:** Experimental | **Capabilities:** `session-aware-routing`, `precise-prefix-cache-routing`, `agentic-api`, `pod-snapshot` | **Modes:** Live Cluster (Reference Environment)

An interactive cloud-hosted coding agent stack composed from five off-the-shelf building blocks (a pluggable frontend from **Google ADK Web**, **kagent**, or **LibreChat (MIT)**, **Agent Substrate** with optional **AX (`google/ax`)** orchestration, unmodified **Hermes Agent** and **OpenCode** harnesses, **`llm-d-router` + `vLLM`**, and **Prometheus + Grafana**) bridged by a headless Python **Session Router** (`session-router/server.py`). Each chat gets an isolated gVisor sandbox that automatically suspends to `0 vCPU / 0 GiB RAM` on user inactivity and resumes transparently on the next message.

![Cloud-Hosted Always-On Sandboxed Agent Architecture](docs/images/architecture_blog1_always_on.png)

## Overview

- **What it demonstrates:**
  - **Unmodified coding harnesses in per-session sandboxes:** Runs stock Hermes Agent or OpenCode inside isolated Agent Substrate gVisor sandboxes with centralized egress policy enforcement and SPIFFE mTLS ingress (`atenet-router`).
  - **Zero-UI-fork front door (`session-router/`):** Exposes OpenAI-compatible `GET /v1/models` and `POST /v1/chat/completions`, deterministically binding each frontend session (`X-Session-Id`) to `agent-<sha256[:32]>`, translating `agent.tool.progress` / `hermes.tool.progress` SSE frames into Markdown deltas, and plugging cleanly into either `ax_controller.py` (`CONTROLLER=ax`) or `substrate_controller.py` (`CONTROLLER=substrate`).
  - **Automatic idle suspend and transparent on-demand resume (`IdleSuspender`):** Suspends idle `RUNNING` actors with `inflight == 0` after `IDLE_TIMEOUT_SECONDS` (default `60 s`) using race-free per-actor locking. On the next message, `session-router` retries transient wake responses while `atenet-router` restores the memory-faithful gVisor snapshot.
  - **Self-hosted open-weight inference via `llm-d` (with optional AI Model Gateway):** Routes multi-turn agent inference through `llm-d` prefix-cache-aware routing, tiered KV caching, and session-aware priority flow control (`x-llm-d-inference-objective`). Optionally layers **Kong AI Gateway** (`--ai-gateway kong`) or **LiteLLM Proxy** (`--ai-gateway litellm`) in front of `llm-d` for API key auth, virtual keys, rate limiting, and token accounting.
  - **Symmetric pluggable frontends (`frontends/`):** Supports **Google ADK Web** (`adk-web`), **kagent** (`kagent`), and **LibreChat (MIT)** (`librechat`) with no default preference and a unified local port (`8080`). `deploy/deploy.sh` requires an explicit `--frontend`.
- **Upstream guides & prerequisites:**
  - [Shared Upstream Prerequisites](../../shared/docs/upstream-prerequisites.md)
  - [Shared AI Model Gateway Guide (Kong & LiteLLM)](../../shared/docs/ai-gateway-guide.md)
  - [Upstream `llm-d` Kong AI Gateway Integration](https://llm-d.ai/docs/operations/integrations/kong)
  - [Upstream `llm-d` LiteLLM Proxy Integration](https://llm-d.ai/docs/operations/integrations/litellm)
  - [Agent Substrate Guide](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate) ([modelserver](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver), [router](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router), [manifests](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/manifests))
  - [Agent Substrate Control Plane (`agent-substrate/substrate`)](https://github.com/agent-substrate/substrate) and [GKE Substrate Setup (`ai-on-gke/substrate-gke`)](https://github.com/ai-on-gke/substrate-gke)
  - [AX (`google/ax`)](https://github.com/google/ax)
  - [Precise Prefix Cache Routing](https://github.com/llm-d/llm-d/tree/main/guides/precise-prefix-cache-routing)
  - [Optimized Baseline](https://github.com/llm-d/llm-d/tree/main/guides/optimized-baseline)

## Repository Structure

| Path | Role | Scope |
| :--- | :--- | :--- |
| `Makefile` | Offline `verify` plus unified `deploy`, `port-forward`, and `teardown` targets | Demo metadata |
| `OWNERS` | Demo maintainers and approvers | Demo metadata |
| `README.md` | Architecture, unified 4-step deployment guide, and reference environment | Demo metadata |
| `demo.yaml` | Catalog Schema v1 manifest | Demo metadata |
| `deploy/deploy.sh` | Idempotent installer (`--frontend`, `--controller substrate\|ax`, `--ai-gateway none\|kong\|litellm`, `--deploy-ai-gateway`, `--port-forward`, `--dry-run`, `--teardown`) | Deployment |
| `deploy/session-router.yaml` | Shared headless `session-router` manifest parameterized for both `substrate` and `ax` controllers and optional AI gateway | Core |
| `deploy/ax/` | AX mode (`CONTROLLER=ax`): parameterized `actor-template-ax.yaml.tmpl`, `workerpool-ax.yaml.tmpl`, `gateway.yaml.tmpl`, `gateway-ai-gateway-egress.yaml.tmpl`, and [AX reference](deploy/ax/README.md) | Controller (ax) |
| `deploy/grafana-always-on-agent-dashboard.json` | Grafana dashboard for prefix cache hit rate, TTFT, and actor states | Observability |
| `session-router/` | Shared OpenAI proxy (`server.py`), `substrate_controller.py`, `ax_controller.py`, `Dockerfile`, and `test_server.py` | Core |
| `frontends/adk-web/` | Google ADK Web `BaseAgent` wrapper (`always_on_agent/`), `Dockerfile`, and `adk-web.yaml` | Frontend (adk-web) |
| `frontends/kagent/` | CNCF `kagent` A2A v0.3 bridge (`a2a_bridge.py`), Helm `values.yaml` overlay, and `kagent-agent.yaml` | Frontend (kagent) |
| `frontends/librechat/` | LibreChat endpoint `ConfigMap` (`librechat-config.yaml`) layered onto shared base | Frontend (librechat) |
| `docs/images/` | Architecture diagrams (`architecture_blog1_always_on.png`, `architecture_blog1_ax.png`) and screenshots | Benchmarks & docs |
| `../../shared/ai-gateway/kong/` | Shared Kong AI Gateway (`kong/ingress v0.24.0`, Kong `v3.9.3` DB-less + KIC `v3.5.0`) values and Gateway API manifests | Shared (../../shared/) |
| `../../shared/ai-gateway/litellm/` | Shared LiteLLM Proxy (`litellm-helm 1.94.1`, `litellm-database:v1.90.2`) Helm values plus PostgreSQL `16` and Redis `7.4-alpine` | Shared (../../shared/) |
| `../../shared/deploy/lib.sh` | Shared `require_frontend`, `render_template`, `install_kagent_helm`, `normalize_image_registry`, and AI gateway helpers (`validate_ai_gateway`, `ai_gateway_upstream_url`, `deploy_ai_gateway`, `teardown_ai_gateway`) | Shared (../../shared/) |
| `../../shared/docs/ai-gateway-guide.md` | Symmetric architecture, header-forwarding, and deploy/verify guide for Kong and LiteLLM in front of `llm-d` | Shared (../../shared/) |
| `../../shared/docs/upstream-prerequisites.md` | Canonical checklist for upstream `llm-d`, `substrate`, and `substrate-gke` | Shared (../../shared/) |
| `../../shared/frontends/kagent/values-base.yaml` | Shared `kagent` `v0.10.7` Helm values with bundled Postgres and stock agents disabled | Shared (../../shared/) |
| `../../shared/frontends/librechat/base.yaml` | Shared MongoDB PVC/Deployment/Service and LibreChat Deployment/Service | Shared (../../shared/) |

## Live Cluster Deployment & Reference Environment

| Field | Reference Environment |
| :--- | :--- |
| Platform | GKE 1.37+ (or local `kind` for AX dev iteration) with Agent Substrate (`ate-api`, `atenet-router`, `atenet-egress`, gVisor `runsc`) |
| Accelerators | NVIDIA H100 / A100-80GB GPUs (`2x TP=2` upstream default; optional TPU v7x GKE overlay) |
| Serving Engine | `vLLM` (`OffloadingConnector` Host-DRAM KV offload) behind `llm-d` EPP (`agent-substrate-epp`) |
| Model | `Qwen/Qwen3-32B` |

### 1. Shared Setup

In your target namespace (`llm-d-agent-substrate` by default), deploy the upstream inference stack and shared router prerequisites once:

1. **Upstream `llm-d` Model Server ([`guides/agent-substrate/modelserver`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver)):** Deploy the `Qwen/Qwen3-32B` model server (`2x TP=2` with `OffloadingConnector` and `--max-model-len=65536`).
2. **Upstream `llm-d` Router ([`guides/agent-substrate/router`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router)):** Deploy `agent-substrate.values.yaml`, exposing `http://agent-substrate-epp.${NAMESPACE}.svc.cluster.local:80/v1` as `LLMD_BASE_URL` / `MODEL_BASE_URL`.
3. **Agent Substrate Runtime ([`ai-on-gke/substrate-gke`](https://github.com/ai-on-gke/substrate-gke)):** Ensure `ate-api`, `atenet-router`, `atelet`, and the worker node pool are healthy, and include `spiffe://cluster.local/ns/${NAMESPACE}/sa/session-router` in `atenet-router`'s `--ingress-allowed-spiffe-ids` allowlist.
4. **Shared Variables, `session-router` Image, and Hermes Secret:**

   ```bash
   export NAMESPACE="${NAMESPACE:-llm-d-agent-substrate}"
   export INTERACTIVE_ATESPACE="${INTERACTIVE_ATESPACE:-agent-hermes-interactive}"
   export IMAGE_REGISTRY="your-registry.example.com/your-project/llmd-demos"

   docker build -f demos/always-on-sandboxed-agent/session-router/Dockerfile \
     -t "${IMAGE_REGISTRY}/session-router:latest" demos/always-on-sandboxed-agent/session-router
   docker push "${IMAGE_REGISTRY}/session-router:latest"

   kubectl -n "${NAMESPACE}" get secret hermes-api-key >/dev/null 2>&1 \
     || kubectl -n "${NAMESPACE}" create secret generic hermes-api-key \
       --from-literal=HERMES_API_KEY="$(openssl rand -hex 24)"
   ```

### 2. Pick a Frontend

Export `FRONTEND` explicitly (no default) and satisfy its one-line prerequisite if needed:

```bash
export FRONTEND=<adk-web|kagent|librechat>
```

| Frontend | Notes & One-Line Prerequisite |
| :--- | :--- |
| **`adk-web`** | Google ADK Web (`2.16.1`). Build & push `frontends/adk-web/Dockerfile` as `${IMAGE_REGISTRY}/always-on-adk-web:latest`. |
| **`kagent`** | CNCF `kagent` (`v0.10.7`) A2A bridge. Requires `helm`; export `KAGENT_NAMESPACE=<dedicated-ns>` if a `kagent` release already exists. |
| **`librechat`** | LibreChat (MIT) + MongoDB PVC. Create Secret `librechat-secrets` (`CREDS_KEY`, `CREDS_IV`, `JWT_SECRET`, `JWT_REFRESH_SECRET`) via `kubectl -n "${NAMESPACE}" create secret generic librechat-secrets --from-literal=CREDS_KEY=$(openssl rand -hex 32) --from-literal=CREDS_IV=$(openssl rand -hex 16) --from-literal=JWT_SECRET=$(openssl rand -hex 32) --from-literal=JWT_REFRESH_SECRET=$(openssl rand -hex 32)`. |

### 3. Choose Session Router Mode

**Why use AX (`google/ax`, recommended)?**

1. **Local-to-cluster (dev-to-prod) experience:** Develop and iterate locally on a `kind` cluster using the same AX `Task` and `Gateway` manifests, then promote cleanly to a production GKE cluster.
2. **Simplified task-to-actor lifecycle and egress management:** Manage each chat session as a declarative `Task` bound to a reusable `Gateway` egress policy rather than raw `kubectl ate` actor commands and per-actor egress ConfigMaps.

![AX path architecture](docs/images/architecture_blog1_ax.png)

Pick one controller mode and run the single `make deploy` command:

- **Option A - Enhanced with AX (`CONTROLLER=ax`, Recommended):**
  1. Complete the AX-specific setup in [`deploy/ax/README.md`](deploy/ax/README.md) (`ax install` v0.4.0, `atenet-router` SPIFFE allowlist for `ax-server` + `session-router`, `workerpool-ax.yaml.tmpl`, `actor-template-ax.yaml.tmpl` for `hermes-ax` or `opencode-ax`, and `gateway.yaml.tmpl`).
  2. Deploy the AX session router and your chosen frontend:
     ```bash
     make -C demos/always-on-sandboxed-agent deploy FRONTEND="${FRONTEND}" CONTROLLER=ax
     ```

- **Option B - Basic: Agent Substrate Direct (`CONTROLLER=substrate`):**
  1. Label the namespace `ate.dev/api-access=true`, grant `editor` on `${INTERACTIVE_ATESPACE}` to `user:system:serviceaccount:${NAMESPACE}:session-router`, ensure your `ActorTemplate` (`hermes` or `opencode`) exists, and create `ConfigMap/interactive-egress-policy` from [`hermes-egress-policy.yaml.tmpl`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/manifests):
     ```bash
     LLMD_HOST="agent-substrate-epp.${NAMESPACE}.svc.cluster.local"
     sed "s/\${LLMD_HOST}/${LLMD_HOST}/g" /path/to/llm-d/guides/agent-substrate/manifests/hermes-egress-policy.yaml.tmpl > /tmp/egress-policy.yaml
     kubectl -n "${NAMESPACE}" create configmap interactive-egress-policy --from-file=egress-policy.yaml=/tmp/egress-policy.yaml
     ```
  2. Deploy the Substrate session router and your chosen frontend:
     ```bash
     make -C demos/always-on-sandboxed-agent deploy FRONTEND="${FRONTEND}" CONTROLLER=substrate
     ```

*(Dry-run any combination without touching a cluster using `./demos/always-on-sandboxed-agent/deploy/deploy.sh --frontend "${FRONTEND}" --controller <ax|substrate> --ai-gateway <none|kong|litellm> --dry-run`.)*

### Optional: Layer an AI Model Gateway (`Kong` or `LiteLLM`)

To route sandboxed actor inference through an AI Model Gateway for API key authentication, virtual keys, rate limiting, and token accounting (default `AI_GATEWAY=none` talks directly to `agent-substrate-epp`), pass `--ai-gateway kong` or `--ai-gateway litellm` (see [Shared AI Model Gateway Guide](../../shared/docs/ai-gateway-guide.md), [Kong upstream guide](https://llm-d.ai/docs/operations/integrations/kong), and [LiteLLM upstream guide](https://llm-d.ai/docs/operations/integrations/litellm)):

| Option | Resolved `MODEL_BASE_URL` | Sandbox Egress Target (`host:port`) |
| :--- | :--- | :--- |
| `AI_GATEWAY=none` (default) | `http://agent-substrate-epp.${NAMESPACE}.svc.cluster.local:80/v1` | `agent-substrate-epp.${NAMESPACE}.svc.cluster.local:80` |
| `AI_GATEWAY=kong` | `http://kong-gateway-proxy.${AI_GATEWAY_NAMESPACE}.svc.cluster.local:80/v1` | `kong-gateway-proxy.${AI_GATEWAY_NAMESPACE}.svc.cluster.local:80` |
| `AI_GATEWAY=litellm` | `http://litellm.${AI_GATEWAY_NAMESPACE}.svc.cluster.local:4000/v1` | `litellm.${AI_GATEWAY_NAMESPACE}.svc.cluster.local:4000` |

1. **Allow egress to the gateway:**
   - **AX mode (`CONTROLLER=ax`):** Apply [`deploy/ax/gateway-ai-gateway-egress.yaml.tmpl`](deploy/ax/gateway-ai-gateway-egress.yaml.tmpl) (`deploy.sh` automatically sets `AX_GATEWAY_NAME=ai-gateway-egress` when `--ai-gateway kong|litellm` is enabled):
     ```bash
     export AI_GATEWAY=kong # or litellm
     export AI_GATEWAY_NAMESPACE="${AI_GATEWAY_NAMESPACE:-ai-gateway}"
     source shared/deploy/lib.sh
     export AI_GATEWAY_HOST="$(ai_gateway_host "${AI_GATEWAY}" "${AI_GATEWAY_NAMESPACE}" "${NAMESPACE}")"
     export AI_GATEWAY_PORT="$(ai_gateway_port "${AI_GATEWAY}")"
     envsubst < demos/always-on-sandboxed-agent/deploy/ax/gateway-ai-gateway-egress.yaml.tmpl | ax apply -f -
     ```
   - **Substrate mode (`CONTROLLER=substrate`):** Point `ConfigMap/interactive-egress-policy` at `${AI_GATEWAY_HOST}` and port `${AI_GATEWAY_PORT}` (`80` for Kong, `4000` for LiteLLM), and configure `MODEL_BASE_URL` and `OPENAI_API_KEY` (`${AI_GATEWAY_API_KEY}`) on your `ActorTemplate`.
2. **Deploy with `--ai-gateway` (and optional `--deploy-ai-gateway`):**
   ```bash
   export AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY:-$(openssl rand -hex 24)}"
   # For LiteLLM also export LITELLM_DB_PASSWORD="$(openssl rand -hex 24)" when DEPLOY_AI_GATEWAY=true
   make -C demos/always-on-sandboxed-agent deploy \
     FRONTEND="${FRONTEND}" CONTROLLER=ax AI_GATEWAY="${AI_GATEWAY}" DEPLOY_AI_GATEWAY=true
   ```
   When `AI_GATEWAY_API_KEY` is set, `deploy/deploy.sh` syncs `Secret/ai-gateway-api-key` in `${NAMESPACE}` so `session-router` passes `MODEL_BASE_URL`, `OPENAI_API_KEY`, and `AI_GATEWAY_API_KEY` cleanly to AX actor tasks.

### 4. Open the UI

All three frontends forward to local port **`8080`** through one command:

```bash
make -C demos/always-on-sandboxed-agent port-forward FRONTEND="${FRONTEND}"
```

*(If local port `8080` is busy, pass `LOCAL_PORT=8081`, and pass `LOCAL_PORT=8081` to `make deploy` when `FRONTEND=librechat`.)*

Open **`http://localhost:8080`** (for `adk-web`, open `http://localhost:8080/dev-ui/`; for `librechat`, register an account on first visit and select **Always-On Agent** -> `hermes-ax` or `hermes` from the model selector).

### Observability (Grafana Dashboard)

If your cluster runs Grafana alongside Prometheus (for example via `kube-prometheus-stack`), import [`deploy/grafana-always-on-agent-dashboard.json`](deploy/grafana-always-on-agent-dashboard.json) and select `$namespace` (`${NAMESPACE}`) and `$atespace` (`${INTERACTIVE_ATESPACE}`) to monitor `vLLM` prefix cache hit rate, TTFT, and Agent Substrate actor states.

## Architecture

1. **Symmetric Frontends (`frontends/adk-web/`, `frontends/kagent/`, `frontends/librechat/`):** **Google ADK Web**, **kagent**, and **LibreChat (MIT)** attach symmetrically to `http://session-router:8090/v1` over OpenAI or A2A protocols without forking any UI.
2. **Headless Session Router (`session-router/server.py` + `ax_controller.py` / `substrate_controller.py`):** Binds each `(X-Session-Id, ActorTemplate)` pair to `agent-<sha256[:32]>`, delegates sandbox lifecycle and transport to the selected controller (`ax` or `substrate`), streams SSE tool progress as Markdown, and runs `IdleSuspender` every `5 s` to suspend actors inactive beyond `60 s`.
3. **Agent Substrate + Unmodified Harnesses:** Runs stock Hermes Agent or OpenCode inside per-session gVisor sandboxes (`SNAPSHOT_FIDELITY_MEMORY` checkpoint/restore) with centralized egress policy enforcement (`Gateway` in AX mode or `EgressPolicy` in Substrate mode).
4. **Optional AI Model Gateway (`Kong` or `LiteLLM`):** When `--ai-gateway kong|litellm` is enabled, sits cleanly between sandboxed harnesses and `llm-d` to enforce API key auth (`Authorization: Bearer <key>`), virtual keys, rate limits, and token accounting while forwarding `X-Session-Id` and `x-llm-d-inference-objective`.
5. **`llm-d-router` + `vLLM`:** Serves `Qwen/Qwen3-32B` with prefix-cache-aware routing, tiered KV cache offloading, and traffic objectives (`x-llm-d-inference-objective`).

For cross-plane optimization *during* active multi-turn sessions (mid-LLM sandbox suspension and mid-tool KV cache offload/prewarm), see the companion Part 2 demo `demos/cross-plane-always-on-agent/`.

## Cleanup

Remove the selected frontend and `session-router` workloads:

```bash
make -C demos/always-on-sandboxed-agent teardown FRONTEND="${FRONTEND}" CONTROLLER=<ax|substrate>
```

If using `CONTROLLER=ax`, see [`deploy/ax/README.md`](deploy/ax/README.md#cleanup-ax-components) to also delete AX Tasks, the `llmd-egress` Gateway, AX ActorTemplates, and WorkerPools.
