# Cross-Plane Always-On Agent Optimization

> **Status:** Experimental | **Capabilities:** `predicted-latency-routing`, `precise-prefix-cache-routing`, `tiered-prefix-cache`, `session-aware-routing`, `agentic-api`, `pod-snapshot` | **Modes:** Live Cluster (Reference Environment)

Delta overlay on [`demos/always-on-sandboxed-agent/`](../always-on-sandboxed-agent/README.md) (Part 1) that coordinates compute and memory across **Agent Substrate** and **`llm-d`** *during* active multi-turn coding sessions. Using a single-container **`xplane`** orchestrator (direct `ateapi-grpc` mid-LLM sandbox suspension, streaming SSE Frame-1 prewarm, split suspend/resume circuit breakers, and predictor-free unconditional suspend directly in front of `agent-substrate-epp`), this overlay serves **3x fixed-pool concurrency (`12/12` vs. `8/12` baseline sessions, `36/36` vs. `24/36` turns)**, cuts **2x oversubscribed p90 latency by `-36.7%`**, and boosts **output throughput by `+21.2%`** with zero duplicate upstream LLM calls and zero sidecars.

![Cross-Plane Always-On Agent Architecture](docs/images/architecture_overview.png)

## Overview

- **What it adds on top of Part 1 (`../always-on-sandboxed-agent/`):**
  - **Single-Container `xplane` CPO (`deploy/02-cpo.yaml`):** Runs directly in front of upstream `guides/agent-substrate/router` (`--infer-url=http://agent-substrate-epp.${LLMD_NAMESPACE}.svc.cluster.local:80`) or an optional symmetric AI Model Gateway (**Kong AI Gateway** via `--ai-gateway kong` or **LiteLLM Proxy** via `--ai-gateway litellm`) with `--actor-backend=ateapi-grpc` (no `ateapi-http-bridge` sidecar), `--prewarm-mode=frame1` (streaming SSE Frame-1 wake with automatic demand-wake fallback for non-streaming calls), `--unconditional-suspend` (no `router-predictor-proxy` required by default), `--in-actor-replay=true` (idempotent `X-Agent-Call-Id` response replay with zero duplicate LLM calls), and split suspend/resume circuit breakers exempting transient `ResourceExhausted` pool-full errors on `ResumeActor`.
  - **Optional Symmetric AI Model Gateway (`--ai-gateway none|kong|litellm`):** Layers **Kong AI Gateway** (`kong-gateway-proxy:80`) or **LiteLLM Proxy** (`litellm:4000`) between `xplane` (or optional `router-predictor-proxy`) and `llm-d` (`agent-substrate-epp:80`) for API key auth, virtual keys, rate limiting, and token accounting while keeping sandboxed actors pinned to `cpo:8085` and forwarding `Authorization: Bearer <key>`, `X-Session-Id`, and `x-llm-d-inference-objective`.
  - **In-Actor Retry Hook (`actor-shim/`):** `cpo_retry_hook.py` and `sitecustomize.py` stamp deterministic `X-Agent-Call-Id` headers and replay transparently after mid-LLM suspend disconnects or `503 X-CPO-Suspended: true`, with a `socket.gethostname()` actor-name fallback when `ACTOR_NAME`/`HOSTNAME` env vars are unset (as in AX gVisor pods).
  - **Optional Router Predictor Proxy (`router-plugin/`, `deploy/01-router-predictor.yaml`):** Opt-in via `--with-router-predictor` (`ENABLE_ROUTER_PREDICTOR=1`) for experiments evaluating TraceLab-calibrated `PreRequest` / `ResponseComplete` advisory hooks (`../../shared/go/tracelab`) and explicit `SessionControlAPI` KV offload/prewarm hints.
  - **Live Benchmarks, Offline Ablation & Telemetry (`bench/`, `deploy/observability/`):** 6-cell live GKE H100 fixed-capacity sweep (`Baseline` vs. `Cross-Plane Optimization` at `Concurrency = 4, 8, 12`), complementary 100-session TraceLab `v0.0.2` offline ablation, and combined Grafana dashboard.
- **Deep dive:** [docs/tech_report.md](docs/tech_report.md)
- **Upstream guides & prerequisites:**
  - [Shared Upstream Prerequisites](../../shared/docs/upstream-prerequisites.md)
  - [Shared AI Model Gateway Guide (Kong & LiteLLM)](../../shared/docs/ai-gateway-guide.md)
  - [Upstream `llm-d` Kong AI Gateway Integration](https://llm-d.ai/docs/operations/integrations/kong)
  - [Upstream `llm-d` LiteLLM Proxy Integration](https://llm-d.ai/docs/operations/integrations/litellm)
  - [Agent Substrate Guide](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate) ([modelserver](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver), [router](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router))
  - [Agent Substrate Control Plane (`agent-substrate/substrate`)](https://github.com/agent-substrate/substrate) and [GKE Substrate Setup (`ai-on-gke/substrate-gke`)](https://github.com/ai-on-gke/substrate-gke)
  - [AX (`google/ax`)](https://github.com/google/ax)
  - [Predicted Latency Routing](https://github.com/llm-d/llm-d/tree/main/guides/predicted-latency-routing)
  - [Precise Prefix Cache Routing](https://github.com/llm-d/llm-d/tree/main/guides/precise-prefix-cache-routing)
  - [Tiered Prefix Cache](https://github.com/llm-d/llm-d/tree/main/guides/tiered-prefix-cache)

## Repository Structure

| Path | Role | Scope |
| :--- | :--- | :--- |
| `Makefile` | Go race tests, `verify`, `deploy`, `deploy-overlay`, `teardown`, and `benchmark` targets | Demo metadata |
| `OWNERS` | Demo maintainers and approvers | Demo metadata |
| `README.md` | Delta layout, hardware provenance, live H100 results, prerequisites, and reproduction guide | Demo metadata |
| `demo.yaml` | Catalog Schema v1 manifest | Demo metadata |
| `../always-on-sandboxed-agent/` | Part 1 base (`adk-web`, `kagent`, `librechat`, `session-router` for `substrate` and `ax`) invoked via `--with-base` / `BASE_DIR` | Part 1 base (reused) |
| `actor-shim/` | In-actor `httpx`/`aiohttp` retry hook (`cpo_retry_hook.py` with `socket.gethostname()` fallback), Python auto-loader (`sitecustomize.py`), OCI volume `Dockerfile`, and unit tests (`test_cpo_retry_hook.py`) | Part 2 overlay |
| `deploy/02-cpo.yaml` | Single-container Phase 2 `xplane` CPO ServiceAccount, Deployment (`ateapi-grpc`, `frame1`, `--unconditional-suspend`), and Service | Part 2 overlay |
| `deploy/01-router-predictor.yaml` | Optional `router-predictor-proxy` Deployment and Service (`--with-router-predictor`, mounts `ConfigMap/tracelab-replay-dataset`) | Part 2 overlay (optional) |
| `deploy/ax/` | AX mode (`CONTROLLER=ax`): `cpo-egress` Gateway (`gateway-cpo-egress.yaml.tmpl`) and symmetric `hermes-ax` / `opencode-ax` ActorTemplate (`actor-template-cpo-ax.yaml.tmpl`) | Controller (ax) |
| `deploy/deploy.sh` | Layered installer (`--base-dir`, `--frontend`, `--controller substrate\|ax`, `--ai-gateway none\|kong\|litellm`, `--ai-gateway-namespace`, `--deploy-ai-gateway`, `--with-base`, `--overlay-only`, `--with-router-predictor`, `--dry-run`, `--teardown`) | Part 2 overlay |
| `deploy/observability/` | Combined cross-plane Grafana dashboard (`grafana-cross-plane-dashboard.json`) | Part 2 overlay |
| `router-plugin/` | Optional Go `router-predictor-proxy` (`predictor.go`, `epp_plugin.go`, `predictor_test.go`, `Dockerfile`) | Part 2 overlay (optional) |
| `bench/` | Live GKE capacity sweep, E2E CPO bench, TraceLab ablation, chart scripts, and JSON results | Benchmarks & docs |
| `docs/` | Technical report (`tech_report.md`) and canonical PNG figures (`docs/images/`) | Benchmarks & docs |
| `../../shared/ai-gateway/` | Symmetric [Kong](../../shared/ai-gateway/kong/README.md) and [LiteLLM](../../shared/ai-gateway/litellm/README.md) AI Model Gateway manifests for `llm-d` | Shared (../../shared/) |
| `../../shared/deploy/lib.sh` | Shared `require_frontend`, `render_template`, `sync_tracelab_configmap`, `normalize_image_registry`, `validate_ai_gateway`, `ai_gateway_upstream_url`, `deploy_ai_gateway`, and `teardown_ai_gateway` helpers | Shared (../../shared/) |
| `../../shared/docs/ai-gateway-guide.md` | Shared integration guide for Kong AI Gateway and LiteLLM Proxy in front of `llm-d` | Shared (../../shared/) |
| `../../shared/docs/upstream-prerequisites.md` | Canonical checklist for upstream `llm-d`, `substrate`, and `substrate-gke` | Shared (../../shared/) |
| `../../shared/go/tracelab/` | Pure-stdlib Go 1.23 TraceLab JSONL loader, train/test split, analytical model, and tool classifier | Shared (../../shared/) |

## Live Cluster Deployment & Reference Environment

The default manifests in `deploy/` layer a single-container `xplane` CPO (`deploy/02-cpo.yaml`) directly onto a Kubernetes cluster running Part 1 (`../always-on-sandboxed-agent/`), Agent Substrate, and the upstream `llm-d` `agent-substrate` inference stack (see [Shared Upstream Prerequisites](../../shared/docs/upstream-prerequisites.md)).

- **Upstream deployment recipe & live benchmark hardware (`bench/results/live_gke_capacity_results.json`):** Both the recommended upstream deployment recipe and the recorded 6-cell live GKE capacity sweep use [`guides/agent-substrate/modelserver/gpu/vllm/gke`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver) (`Qwen/Qwen3-32B`, `2x TP=2` replicas on `4x NVIDIA H100 80GB HBM3` GPUs, `docker.io/vllm/vllm-openai:v0.34.0` with `300 GiB` Host-DRAM `OffloadingConnector` per pod and 64k YaRN context, applying the `rope_parameters` `rope_theta: 1000000.0` compatibility fix for `v0.34.0`/`transformers` v5) behind upstream [`guides/agent-substrate/router`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router) (`agent-substrate-epp:80`):

| Field | Saved Benchmark Hardware Provenance (`bench/results/live_gke_capacity_results.json`) |
| :--- | :--- |
| Platform | GKE 1.32+ with Agent Substrate (`ateworker-gvisor` fixed 4-slot pool: `2` workers x `4 vCPU / 8,448 MiB`, `2 vCPU / 4 GiB` per actor) + single-container `xplane` (`ateapi-grpc` + `frame1` + `--unconditional-suspend`) |
| Accelerators | `4x NVIDIA H100 80GB HBM3` GPUs (`2x TP=2` decode replicas on `a3-highgpu-4g`) |
| Serving Engine | `vLLM v0.34.0` (`OffloadingConnector`, `300 GiB` Host-DRAM KV offload per pod) behind `llm-d` `agent-substrate-epp` |
| Model | `Qwen/Qwen3-32B` |

### Key Live GKE Benchmark Results (Fixed 4-Slot Actor Pool, H100 `2x TP=2`, `vLLM v0.34.0`)

![Live GKE Fixed-Capacity Benchmark: Concurrent Sessions Served and Throughput](docs/images/live_gke_capacity_sweep.png)

| Concurrency | Arm | Sessions OK | Turns OK | Wall (s) | Turns/min | Out tok/s | Turn Lat p50 / p90 (ms) | vLLM TTFT p50 (ms) | Mean Run Actors | Suspends / Replays | Prefix Hit | GPU->CPU (GB) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | Baseline | 4/4 (100.0%) | 12/12 | 26.22 | 27.46 | 89.35 | 6,920.1 / 11,230.5 | 83.33 | 3.38 | 0 / 0 | 81.25% | 18.32 |
| 4 | Cross-Plane Optimization | 4/4 (100.0%) | 12/12 | 26.97 | 26.70 | 82.32 | 6,960.4 / 11,346.5 | 76.67 | **1.31** | 21 / 21 | 80.37% | 18.37 |
| 8 | Baseline | 8/8 (100.0%) | 24/24 | 41.16 | 34.99 | 95.60 | 6,332.7 / 26,323.6 | 87.14 | 3.25 | 0 / 0 | 77.78% | 35.80 |
| 8 | Cross-Plane Optimization | 8/8 (100.0%) | 24/24 | **35.48** | **40.59** | **115.87** | 6,500.2 / **16,667.1** | **72.00** | **2.65** | 13 / 13 | 78.37% | 36.57 |
| 12 | Baseline | 8/12 (66.7%) | 24/36 | 35.45 | 40.62 | 111.06 | 6,356.1 / 17,930.1 | 72.35 | 3.53 | 0 / 0 | 77.80% | 36.27 |
| 12 | Cross-Plane Optimization | **12/12 (100.0%)** | **36/36** | 52.84 | **40.88** | **114.99** | 6,486.2 / 27,153.2 | 74.00 | **2.65** | 19 / 19 | 78.44% | 55.67 |

*Single sweep (`1` run per cell, `3` multi-turn Bash rounds per session, `3.0 s` tool sleep, `0.4 s` launch stagger, `22.0 s` admission timeout, ~10k-token unique session context). Across all 6 cells: `vllm:time_to_first_token_seconds_count == xplane.direct_sync_requests` (`22, 21, 37, 38, 37, 57`) with exact 1:1 token parity and `0` synthetic prewarm inflation.*

- **3x fixed-pool oversubscription (`Concurrency = 12` on 4 slots):** Baseline dropped 4/12 sessions (`66.7%`, `24/36` turns, `turn_1:no_worker_room_503`), while Cross-Plane Optimization completed **12/12 (`100.0%`)** sessions (`36/36` turns, `+50.0%` completed turns, `0` errors).
- **2x fixed-pool oversubscription (`Concurrency = 8` on 4 slots):** Cross-Plane Optimization cut wall time by **`-13.8%`** (`41.16 s -> 35.48 s`), cut p90 turn latency by **`-36.7%`** (`26,323.6 ms -> 16,667.1 ms`), and increased output throughput by **`+21.2%`** (`95.60 -> 115.87 tok/s`) and turns/min by **`+16.0%`** (`34.99 -> 40.59`).
- **At-capacity (`Concurrency = 4` on 4 slots):** Mean active running actors dropped **`-61.2%`** (`3.38 -> 1.31`) with `+40.25 ms` (`+0.58%`) p50 turn latency delta (within run-to-run variance) and `21/21` (`100%`) replay hits.
- **Split circuit breakers proved live:** Under live `Concurrency = 8` and `Concurrency = 12` oversubscription, `ateapi-grpc` `ResumeActor` encountered `8` and `12` transient pool-full `ResourceExhausted` responses, yet `suspend_breaker_open_transitions = 0`, `resume_breaker_open_transitions = 0`, and `control_errors_fail_open = 0` across all 6 cells.
- **Live AX `hermes-ax-cpo` end-to-end validation:** Verified on live GKE AX with unmodified Hermes Agent, `cpo-egress` Gateway, and `actor-shim/cpo_retry_hook.py` (`socket.gethostname()` fallback): **`27/27` streamed SSE requests**, **`10` mid-LLM suspends**, **`9/9` replay hits**, and **`0` errors**.

### Prerequisites

1. **Upstream `llm-d` Model Server & Router Stack:** Deploy [`guides/agent-substrate/modelserver`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver) (`Qwen/Qwen3-32B`, `2x TP=2` H100/A100-80GB default with `OffloadingConnector` Host-DRAM offload; optional TPU v7x GKE overlay) and [`guides/agent-substrate/router`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router) (`agent-substrate.values.yaml`, exposing `http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80/v1`, matching the default `UPSTREAM_LLMD_URL=http://agent-substrate-epp.${LLMD_NAMESPACE}.svc.cluster.local:80` with `LLMD_NAMESPACE=llm-d-agent-substrate`). Override `LLMD_NAMESPACE` if deploying the demo into a different `${NAMESPACE}` than the `llm-d` router.
2. **Part 1 Base Demo:** Check out `demos/always-on-sandboxed-agent/` alongside this directory, or pass `--base-dir <path>` / `BASE_DIR=<path>` (required if Part 1 is in a separate checkout or stacked PR). If Part 1 is already deployed in `${NAMESPACE}`, pass `--overlay-only` (or run `make deploy-overlay`).
3. **Agent Substrate Access:** Grant ServiceAccount `cpo` `editor` permissions on `${INTERACTIVE_ATESPACE}` (`agent-hermes-interactive` by default) and label `${NAMESPACE}` with `ate.dev/api-access=true`.
4. **Single Container Image (`xplane`):** The default Phase 2 deployment (`deploy/02-cpo.yaml`) needs only **one** container image (`${XPLANE_IMAGE}`, no `ateapi-http-bridge` sidecar and no `router-predictor-proxy` required):
   ```bash
   export IMAGE_REGISTRY="your-registry.example.com/your-project/llmd-demos"

   # Build single-container xplane (ateapi-grpc + frame1 + unconditional-suspend)
   git clone https://github.com/liu-cong/xplane.git /tmp/xplane
   docker build -t "${IMAGE_REGISTRY}/xplane:v0.2.0" /tmp/xplane
   docker push "${IMAGE_REGISTRY}/xplane:v0.2.0"
   ```
5. **Optional `router-predictor-proxy` & TraceLab Dataset (`--with-router-predictor` only):** Not needed for the default Phase 2 deployment. If you opt in to `--with-router-predictor` (`ENABLE_ROUTER_PREDICTOR=1`) to test explicit `SessionControlAPI` KV offload/prewarm hints, also build `${IMAGE_REGISTRY}/router-predictor-proxy:latest` from repo root (`docker build -f demos/cross-plane-always-on-agent/router-plugin/Dockerfile -t "${IMAGE_REGISTRY}/router-predictor-proxy:latest" .`) and supply the 200-session [`uw-syfi/TraceLab` `v0.0.2`](https://github.com/uw-syfi/TraceLab/releases/tag/v0.0.2) JSONL subset via `TRACELAB_DATASET_FILE=/path/to/replay_sessions.jsonl` (compressed automatically into `ConfigMap/tracelab-replay-dataset` under 700 KB).

### Deploy & Reproduce

When invoking Part 1 (`--with-base` or `deploy` without `--overlay-only`), `FRONTEND` is required (`adk-web`, `kagent`, or `librechat`, with no default). Pass `CONTROLLER=ax` (or `--controller ax`) for the AX (`google/ax`) Task/Gateway control plane, or leave the default `CONTROLLER=substrate` for direct Agent Substrate. Pass `AI_GATEWAY=kong` or `AI_GATEWAY=litellm` (default: `none`) to route `xplane` CPO upstream through a symmetric AI Model Gateway in front of `llm-d`:

```bash
# Preview Part 2 cross-plane manifests standalone (single-container xplane, 3 K8s objects)
./deploy/deploy.sh --dry-run
./deploy/deploy.sh --controller ax --dry-run
./deploy/deploy.sh --ai-gateway kong --dry-run
./deploy/deploy.sh --ai-gateway litellm --dry-run

# Preview optional router-predictor-proxy layered in (5 K8s objects)
./deploy/deploy.sh --with-router-predictor --dry-run

# Preview full stacked Part 1 + Part 2 manifests (explicit --frontend required)
./deploy/deploy.sh --base-dir ../always-on-sandboxed-agent --with-base --frontend adk-web --controller substrate --dry-run
./deploy/deploy.sh --base-dir ../always-on-sandboxed-agent --with-base --frontend adk-web --controller ax --ai-gateway kong --dry-run

# Deploy Part 1 base (adk-web | kagent | librechat) + Part 2 overlay
export IMAGE_REGISTRY="your-registry.example.com/your-project/llmd-demos"
export NAMESPACE="llm-d-agent-substrate"
make -C demos/cross-plane-always-on-agent deploy FRONTEND=adk-web CONTROLLER=substrate
# Or with AX Task/Gateway lifecycle (wires AX_GATEWAY_NAME=cpo-egress on session-router):
make -C demos/cross-plane-always-on-agent deploy FRONTEND=adk-web CONTROLLER=ax
# Or with Kong AI Gateway or LiteLLM Proxy in front of llm-d (set AI_GATEWAY_API_KEY and, for LiteLLM, LITELLM_DB_PASSWORD):
export AI_GATEWAY_API_KEY="$(openssl rand -hex 24)"
make -C demos/cross-plane-always-on-agent deploy FRONTEND=adk-web CONTROLLER=substrate AI_GATEWAY=kong DEPLOY_AI_GATEWAY=true
# make -C demos/cross-plane-always-on-agent deploy FRONTEND=adk-web CONTROLLER=substrate AI_GATEWAY=litellm DEPLOY_AI_GATEWAY=true

# Or layer ONLY Part 2 onto an already-running Part 1 namespace (no FRONTEND needed)
make -C demos/cross-plane-always-on-agent deploy-overlay CONTROLLER=substrate
# With AX, --overlay-only also updates deployment/session-router with AX_GATEWAY_NAME=cpo-egress:
make -C demos/cross-plane-always-on-agent deploy-overlay CONTROLLER=ax AI_GATEWAY=kong

# Optional: reproduce the live fixed-capacity sweep (inside cluster bench-driver)
make -C demos/cross-plane-always-on-agent benchmark

# Optional: regenerate live GKE charts from committed JSON
uv run --with matplotlib --with numpy python3 bench/generate_live_gke_charts.py

# Optional: reproduce the complementary offline 100-session TraceLab v0.0.2 ablation
DATASET_PATH=/path/to/replay_sessions.jsonl python3 bench/run_tracelab_ablation.py
uv run --with matplotlib python3 bench/generate_charts.py
```

### Optional AI Model Gateway (`--ai-gateway kong|litellm`)

For multi-tenant API key authentication, virtual keys, rate limiting, and token accounting in front of `llm-d`, enable either **Kong AI Gateway** ([upstream guide](https://llm-d.ai/docs/operations/integrations/kong)) or **LiteLLM Proxy** ([upstream guide](https://llm-d.ai/docs/operations/integrations/litellm)) symmetrically via `--ai-gateway <none|kong|litellm>` (see [`../../shared/docs/ai-gateway-guide.md`](../../shared/docs/ai-gateway-guide.md)):

- **Traffic path:** `Sandbox -> xplane CPO (:8085) -> [optional router-predictor-proxy (:8086)] -> AI Model Gateway (Kong :80 or LiteLLM :4000) -> llm-d (agent-substrate-epp:80)`.
- **Actor pinning preserved:** Sandboxed actors keep `MODEL_BASE_URL=http://cpo.${NAMESPACE}.svc.cluster.local:8085/v1` and `AX_GATEWAY_NAME=cpo-egress` (in AX mode) so mid-LLM suspend/replay continues to terminate at `cpo:8085`. Only `cpo` (or optional `router-predictor-proxy`) shifts its upstream target to `kong-gateway-proxy.<ai-gateway-namespace>.svc.cluster.local:80` or `litellm.<ai-gateway-namespace>.svc.cluster.local:4000`.
- **Credential passthrough:** Set `AI_GATEWAY_API_KEY` (and `LITELLM_DB_PASSWORD` for LiteLLM when deploying via `--deploy-ai-gateway`). `deploy/deploy.sh` syncs `Secret/ai-gateway-api-key` in `${NAMESPACE}` for `session-router`, and `deploy/ax/actor-template-cpo-ax.yaml.tmpl` wires `OPENAI_API_KEY` and `AI_GATEWAY_API_KEY`. Both `actor-shim/cpo_retry_hook.py` and `xplane` (plus optional `router-predictor-proxy`) forward `Authorization: Bearer <key>` verbatim to the AI Model Gateway.

### AX (`google/ax`) Mode (`CONTROLLER=ax`)

Part 2 supports Part 1's `CONTROLLER=ax` mode symmetrically for both **Hermes** (`HARNESS_WORKLOAD=hermes`, `ACTOR_TEMPLATE=hermes-ax`) and **OpenCode** (`HARNESS_WORKLOAD=opencode`, `ACTOR_TEMPLATE=opencode-ax`) with zero harness preference. After completing the Part 1 AX prerequisites in [`../always-on-sandboxed-agent/deploy/ax/README.md`](../always-on-sandboxed-agent/deploy/ax/README.md) (`ax install` v0.4.0, `atenet-router` SPIFFE allowlist, and `workerpool-ax.yaml.tmpl`):

1. **Build and push the `cpo-shim` OCI image volume** (read-only `/opt/cpo-shim` volume packaging `cpo_retry_hook.py` and `sitecustomize.py`, world-readable `0644` for `ax-runner` UID `1000`; `cpo_retry_hook.py` automatically falls back to `socket.gethostname()` when AX gVisor pods do not inject `ACTOR_NAME` or `HOSTNAME` env vars):

   ```bash
   docker build -f demos/cross-plane-always-on-agent/actor-shim/Dockerfile \
     -t "${IMAGE_REGISTRY}/cpo-shim:latest" demos/cross-plane-always-on-agent/actor-shim
   docker push "${IMAGE_REGISTRY}/cpo-shim:latest"
   export CPO_SHIM_VOLUME_IMAGE="$(docker inspect --format='{{range .RepoDigests}}{{println .}}{{end}}' "${IMAGE_REGISTRY}/cpo-shim:latest" | grep -m1 "^${IMAGE_REGISTRY}/cpo-shim@")"
   ```

2. **Create the Part 2 AX `cpo-egress` Gateway** (`deploy/ax/gateway-cpo-egress.yaml.tmpl`, allowing HTTP egress to `cpo.${NAMESPACE}.svc.cluster.local:8085`):

   ```bash
   envsubst < demos/cross-plane-always-on-agent/deploy/ax/gateway-cpo-egress.yaml.tmpl | ax apply -f -
   ```

3. **Create the CPO-wired AX `ActorTemplate`** (`deploy/ax/actor-template-cpo-ax.yaml.tmpl`, setting `MODEL_BASE_URL=http://cpo.${NAMESPACE}.svc.cluster.local:8085/v1`, `OPENAI_API_KEY`/`AI_GATEWAY_API_KEY`, `CPO_RETRY_ENABLED=true`, `PYTHONPATH=/opt/cpo-shim`, and mounting `/opt/cpo-shim` alongside `/opt/ax`):

   ```bash
   # Set HARNESS_WORKLOAD=hermes ACTOR_TEMPLATE=hermes-ax OR HARNESS_WORKLOAD=opencode ACTOR_TEMPLATE=opencode-ax
   # Set AI_GATEWAY_API_KEY=none when AI_GATEWAY=none, or your Kong/LiteLLM key when AI_GATEWAY=kong|litellm
   export AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY:-none}"
   envsubst < demos/cross-plane-always-on-agent/deploy/ax/actor-template-cpo-ax.yaml.tmpl | kubectl ate create actor-template -f -
   ```

4. **Deploy with `CONTROLLER=ax`** (`make -C demos/cross-plane-always-on-agent deploy FRONTEND=<fe> CONTROLLER=ax` or `deploy-overlay CONTROLLER=ax`). This forwards `--controller ax` to Part 1 and wires `AX_GATEWAY_NAME=cpo-egress` on `session-router` so every AX `Task` binds to `cpo-egress`.

Import `deploy/observability/grafana-cross-plane-dashboard.json` into Grafana (**Dashboards -> Import -> Upload dashboard JSON file**, selecting your Prometheus datasource) for combined cross-plane observability.

## Architecture

1. **Part 1 Interactive Front Door (`../always-on-sandboxed-agent/`):** Symmetric frontends (**Google ADK Web**, **kagent**, or **LibreChat (MIT)**), headless `session-router` (`CONTROLLER=substrate` or `CONTROLLER=ax` with `AX_GATEWAY_NAME=cpo-egress`), Agent Substrate SPIFFE mTLS ingress, and `IdleSuspender`.
2. **Single-Container Cross-Plane Orchestrator (`xplane`, `deploy/02-cpo.yaml`):** Phase 2 Topology 1 replay orchestrator sitting in front of `agent-substrate-epp:80` (or the optional AI Model Gateway when `--ai-gateway kong|litellm` is enabled; no `router-predictor-proxy` and no `ateapi-http-bridge` sidecar by default). Calls Agent Substrate `SuspendActor`/`ResumeActor` over direct TLS/mTLS gRPC (`--actor-backend=ateapi-grpc`), triggers Frame-1 streaming SSE wake (`--prewarm-mode=frame1`, automatically falling back to demand wake for `stream: false`), suspends unconditionally during LLM waits (`--unconditional-suspend --in-actor-replay=true`), relays `Authorization: Bearer <key>` verbatim, and isolates suspend/resume circuit breakers so transient `ResourceExhausted` responses on `ResumeActor` never disable `SuspendActor`.
   - **Dual-controller nuance in AX mode (`CONTROLLER=ax`):** `session-router` uses AX `Task` / `Gateway` (`cpo-egress`) for session creation and idle suspension, while `xplane` calls Agent Substrate `SuspendActor`/`ResumeActor` directly underneath AX over `ateapi-grpc` on the mid-LLM hot path for sub-100 ms suspend/resume latency.
3. **In-Actor Retry Hook (`actor-shim/cpo_retry_hook.py`, `actor-shim/sitecustomize.py`):** Thin `httpx`/`aiohttp` transport wrapper inside unmodified coding harnesses (`hermes` / `hermes-ax` and `opencode` / `opencode-ax`) that resolves the actor identity from `ACTOR_NAME`, `HOSTNAME`, or `socket.gethostname()`, stamps deterministic `X-Agent-Call-Id` headers, and replays transparently after mid-LLM suspend disconnects or `503 X-CPO-Suspended: true`.
4. **Optional AI Model Gateway (`Kong` or `LiteLLM`, `--ai-gateway kong|litellm`):** Sits between `xplane` (or optional `router-predictor-proxy`) and `llm-d` (`agent-substrate-epp:80`) to enforce API key authentication, virtual keys, RPM/TPM rate limiting, and token accounting while forwarding `X-Session-Id` and `x-llm-d-inference-objective`.
5. **Optional Router Predictor Proxy (`router-plugin/`, `--with-router-predictor`):** Standalone Go proxy implementing TraceLab-calibrated `PreRequest` / `ResponseComplete` hooks and `SessionControlAPI` KV offload/prewarm for offline/experimental comparisons.

![Single-Actor Mid-LLM Suspension, Replay, and Mid-Tool KV Offload Sequence](docs/images/mid_llm_suspend_sequence.png)

## Cleanup

Remove the Part 2 cross-plane workloads (`cpo`, plus optional `router-predictor-proxy` and `tracelab-replay-dataset` if deployed) from your namespace:

```bash
make -C demos/cross-plane-always-on-agent teardown
# Include AI_GATEWAY=<kong|litellm> DEPLOY_AI_GATEWAY=true to also remove the AI Model Gateway:
# make -C demos/cross-plane-always-on-agent teardown AI_GATEWAY=kong DEPLOY_AI_GATEWAY=true

# To also tear down Part 1 base workloads (requires --frontend; optional --controller, --ai-gateway):
./deploy/deploy.sh --base-dir ../always-on-sandboxed-agent --with-base --frontend adk-web --controller <substrate|ax> --ai-gateway <none|kong|litellm> --teardown
```

If using `CONTROLLER=ax` with `--overlay-only` teardown while keeping Part 1 running, restore `session-router` to Part 1's `llmd-egress` Gateway (`kubectl -n "${NAMESPACE}" set env deployment/session-router AX_GATEWAY_NAME=llmd-egress`) and delete the `cpo-egress` Gateway (`ax delete gateway cpo-egress -a "${INTERACTIVE_ATESPACE}"`).
