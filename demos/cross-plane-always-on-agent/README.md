# Cross-Plane Always-On Agent Optimization

> **Status:** Experimental | **Capabilities:** `predicted-latency-routing`, `precise-prefix-cache-routing`, `tiered-prefix-cache`, `session-aware-routing`, `agentic-api`, `pod-snapshot` | **Modes:** Live Cluster (Reference Environment)

Delta overlay on [`demos/always-on-sandboxed-agent/`](../always-on-sandboxed-agent/README.md) (Part 1) that coordinates compute and memory across **Agent Substrate** and **`llm-d`** *during* active multi-turn coding sessions. Combining mid-LLM sandbox suspension (**Plane A**) with mid-tool KV cache offload and proactive prewarm (**Plane B**) serves **2x-3x more concurrent coding sessions on fixed hardware** (`8/8` vs. `4/8` baseline at `2x` load; `12/12` vs. `7/12` baseline at `3x` load) with zero duplicate LLM calls and lower live TTFT.

![Cross-Plane Always-On Agent Architecture](docs/images/architecture_overview.png)

## Overview

- **What it adds on top of Part 1 (`../always-on-sandboxed-agent/`):**
  - **Plane A (Mid-LLM Actor Suspend & Idempotent Replay):** `xplane` CPO (`deploy/02-cpo.yaml`, `--infer-mode=direct-sync --in-actor-replay=true`) pairs with `actor-shim/cpo_retry_hook.py` to suspend idle gVisor sandboxes during `6-30 s` LLM waits and replay completed responses keyed by `X-Agent-Call-Id` with zero duplicate upstream inference calls.
  - **Plane B (Mid-Tool KV Cache Offload & Prewarm):** `router-plugin/` (`deploy/01-router-predictor.yaml`) implements `llm-d-router`-shaped `PreRequest` (`E[T_llm]`) and `ResponseComplete` (`E[T_tool]`) hooks calibrated via `../../shared/go/tracelab`, gating `vLLM` `OffloadingConnector` KV offload and proactive `max_tokens=1` prewarm.
  - **Cross-Plane Benchmarks & Telemetry (`bench/`, `deploy/observability/`):** 12-cell live GKE fixed-capacity sweep, deterministic 100-session TraceLab `v0.0.2` 5-arm ablation, and combined Grafana dashboard.
- **Deep dive:** [docs/tech_report.md](docs/tech_report.md)
- **Upstream guides & prerequisites:**
  - [Shared Upstream Prerequisites](../../shared/docs/upstream-prerequisites.md)
  - [Agent Substrate Guide](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate) ([modelserver](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver), [router](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router))
  - [Agent Substrate Control Plane (`agent-substrate/substrate`)](https://github.com/agent-substrate/substrate) and [GKE Substrate Setup (`ai-on-gke/substrate-gke`)](https://github.com/ai-on-gke/substrate-gke)
  - [Predicted Latency Routing](https://github.com/llm-d/llm-d/tree/main/guides/predicted-latency-routing)
  - [Precise Prefix Cache Routing](https://github.com/llm-d/llm-d/tree/main/guides/precise-prefix-cache-routing)
  - [Tiered Prefix Cache](https://github.com/llm-d/llm-d/tree/main/guides/tiered-prefix-cache)

## Repository Structure

| Path | Role | Scope |
| :--- | :--- | :--- |
| `Makefile` | Go race tests, `verify`, `deploy`, `deploy-overlay`, `teardown`, and `benchmark` targets | Demo metadata |
| `OWNERS` | Demo maintainers and approvers | Demo metadata |
| `README.md` | Delta layout, hardware provenance, prerequisites, and reproduction guide | Demo metadata |
| `demo.yaml` | Catalog Schema v1 manifest | Demo metadata |
| `../always-on-sandboxed-agent/` | Part 1 base (`adk-web`, `kagent`, `librechat`, `session-router`) invoked via `--with-base` / `BASE_DIR` | Part 1 base (reused) |
| `actor-shim/` | In-actor `httpx`/`aiohttp` retry hook (`cpo_retry_hook.py`) and unit tests (`test_cpo_retry_hook.py`) | Part 2 overlay |
| `deploy/01-router-predictor.yaml` | `router-predictor-proxy` Deployment and Service mounting `ConfigMap/tracelab-replay-dataset` | Part 2 overlay |
| `deploy/02-cpo.yaml` | `xplane` CPO Topology 1 ServiceAccount, Deployment, and Service | Part 2 overlay |
| `deploy/deploy.sh` | Layered installer (`--base-dir`, `--frontend`, `--with-base`, `--overlay-only`, `--dry-run`, `--teardown`) | Part 2 overlay |
| `deploy/observability/` | Combined Plane A + Plane B Grafana dashboard (`grafana-cross-plane-dashboard.json`) | Part 2 overlay |
| `router-plugin/` | Go `router-predictor-proxy` (`predictor.go`, `epp_plugin.go`, `predictor_test.go`, `Dockerfile`) | Part 2 overlay |
| `bench/` | Live GKE capacity sweep, E2E CPO bench, TraceLab ablation, chart scripts, and JSON results | Benchmarks & docs |
| `docs/` | Technical report (`tech_report.md`) and canonical PNG figures (`docs/images/`) | Benchmarks & docs |
| `../../shared/deploy/lib.sh` | Shared `require_frontend`, `render_template`, `sync_tracelab_configmap`, and `normalize_image_registry` helpers | Shared (../../shared/) |
| `../../shared/docs/upstream-prerequisites.md` | Canonical checklist for upstream `llm-d`, `substrate`, and `substrate-gke` | Shared (../../shared/) |
| `../../shared/go/tracelab/` | Pure-stdlib Go 1.23 TraceLab JSONL loader, train/test split, analytical model, and tool classifier | Shared (../../shared/) |

## Live Cluster Deployment & Reference Environment

The manifests in `deploy/` layer `router-predictor-proxy` and `xplane` CPO onto a Kubernetes cluster running Part 1 (`../always-on-sandboxed-agent/`), Agent Substrate, and the upstream `llm-d` `agent-substrate` inference stack (see [Shared Upstream Prerequisites](../../shared/docs/upstream-prerequisites.md)).

- **Recommended upstream deployment recipe:** Deploy [`guides/agent-substrate/modelserver`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver) (`Qwen/Qwen3-32B`, `2x TP=2` H100/A100-80GB GPU default with `OffloadingConnector` Host-DRAM offload and `--max-model-len=65536`; optional TPU v7x GKE overlay) and [`guides/agent-substrate/router`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router) (`agent-substrate.values.yaml`, exposing `http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80/v1`).
- **Saved benchmark hardware provenance (recorded JSONs in `bench/results/`):** The 12-cell live GKE capacity sweep (`bench/results/live_gke_capacity_results.json`) was recorded on a fixed 4-slot `ateworker-gvisor` pool backed by `8x NVIDIA A100-SXM4-40GB` GPUs (`2x TP=4` replicas) running `vLLM v0.31.0` (`OffloadingConnector`, `128 GiB` Host-DRAM KV offload per pod) and `Qwen/Qwen3-32B`:

| Field | Saved Benchmark Hardware Provenance (`bench/results/live_gke_capacity_results.json`) |
| :--- | :--- |
| Platform | GKE 1.32+ with Agent Substrate (`ateworker-gvisor` fixed 4-slot pool: `2` workers x `4 vCPU / 8,448 MiB`, `2 vCPU / 4 GiB` per actor) + `xplane` CPO |
| Accelerators | `8x NVIDIA A100-SXM4-40GB` GPUs (`2x TP=4` decode replicas) |
| Serving Engine | `vLLM v0.31.0` (`OffloadingConnector`, `128 GiB` Host-DRAM KV offload per pod) behind `llm-d` EPP |
| Model | `Qwen/Qwen3-32B` |

### Key Live Benchmark Results (Fixed 4-Slot Actor Pool)

![Live GKE Fixed-Capacity Benchmark: Concurrent Sessions Served and Throughput](docs/images/live_gke_capacity_sweep.png)

- **Concurrency capacity:** `100%` of sessions served at `2x` (`8/8` vs. `4/8` baseline) and `3x` (`12/12` vs. `7/12` baseline) worker-pool oversubscription while keeping `peak_running_actors <= 4`.
- **Throughput & latency:** `+51.1%` turns/min at `N=8` (`33.34` vs. `22.07`), `+22.3%` output tok/s at `N=12` (`98.04` vs. `80.15` Plane A; `88.69` Combined), `+2.9` to `+8.1` pp live `vLLM` prefix-cache hit rate (`87.0%` vs. `79.0%` at `N=12`), and `-5.3%` to `-11.3%` live `vLLM` TTFT p50 (`172.9-182.5 ms` vs. `191.7-196.0 ms`) with zero duplicate LLM calls.

### Prerequisites

1. **Upstream `llm-d` Model Server & Router Stack:** Deploy [`guides/agent-substrate/modelserver`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver) (`Qwen/Qwen3-32B`, `2x TP=2` H100/A100-80GB default with `OffloadingConnector` Host-DRAM offload; optional TPU v7x GKE overlay) and [`guides/agent-substrate/router`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router) (`agent-substrate.values.yaml`, exposing `http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80/v1`, matching the default `UPSTREAM_LLMD_URL=http://agent-substrate-epp.${LLMD_NAMESPACE}.svc.cluster.local:80` with `LLMD_NAMESPACE=llm-d-agent-substrate`). Override `LLMD_NAMESPACE` if deploying the demo into a different `${NAMESPACE}` than the `llm-d` router.
   - **Plane A (mid-LLM actor suspend and replay)** works out of the box with upstream `guides/agent-substrate/router`.
   - **Plane B KV hints (`SESSION_CONTROL_URL`)** default to `http://router-predictor-proxy:8086`, which implements `SessionControlAPI` (`/v1alpha/sessions/{id}/{archive,prefetch}`) in front of `llm-d-router` / `vLLM`.
2. **Part 1 Base Demo:** Check out `demos/always-on-sandboxed-agent/` alongside this directory, or pass `--base-dir <path>` / `BASE_DIR=<path>` (required if Part 1 is in a separate checkout or stacked PR). If Part 1 is already deployed in `${NAMESPACE}`, pass `--overlay-only` (or run `make deploy-overlay`).
3. **TraceLab Dataset (`data/replay_sessions.jsonl`):** `data/replay_sessions.jsonl` is **not** committed to this repository. Obtain or prepare the 200-session JSONL replay subset from [`uw-syfi/TraceLab` `v0.0.2`](https://github.com/uw-syfi/TraceLab/releases/tag/v0.0.2) (each line holding `session_id`, `provider`, and `rounds[]`), then either place it at `demos/cross-plane-always-on-agent/data/replay_sessions.jsonl`, pass `TRACELAB_DATASET_FILE=/path/to/replay_sessions.jsonl` (compressed automatically via `sync_tracelab_configmap` into ConfigMap `tracelab-replay-dataset` under 700 KB), or pre-create `tracelab-replay-dataset` in `${NAMESPACE}`.
4. **Agent Substrate Access:** Grant ServiceAccount `cpo` `editor` permissions on `${INTERACTIVE_ATESPACE}` (`agent-hermes-interactive` by default) and label `${NAMESPACE}` with `ate.dev/api-access=true`.
5. **Images (`router-predictor-proxy`, `xplane`, and `ateapi-http-bridge`):** `deploy/01-router-predictor.yaml` and `deploy/02-cpo.yaml` require three container images pushed to `${IMAGE_REGISTRY}` (or overridden via `ROUTER_PREDICTOR_IMAGE`, `XPLANE_IMAGE`, and `ATEAPI_HTTP_BRIDGE_IMAGE`):
   ```bash
   export IMAGE_REGISTRY="your-registry.example.com/your-project/llmd-demos"

   # 1. Build router-predictor-proxy from the llm-d-demos repository root
   #    (so router-plugin/Dockerfile can consume shared/go/tracelab/)
   docker build -f demos/cross-plane-always-on-agent/router-plugin/Dockerfile \
     -t "${IMAGE_REGISTRY}/router-predictor-proxy:latest" .
   docker push "${IMAGE_REGISTRY}/router-predictor-proxy:latest"

   # 2. Build xplane from https://github.com/liu-cong/xplane (or set XPLANE_IMAGE)
   git clone https://github.com/liu-cong/xplane.git /tmp/xplane
   docker build -t "${IMAGE_REGISTRY}/xplane:v0.1.0" /tmp/xplane
   docker push "${IMAGE_REGISTRY}/xplane:v0.1.0"

   # 3. Supply ateapi-http-bridge (external sidecar image, not shipped in llm-d-demos)
   #    Listens on :8089 (GET /healthz, POST /v1/atespaces/{as}/actors/{actor}/{suspend,resume})
   #    and forwards authenticated gRPC calls to api.ate-system.svc:443 via --token-file=/var/run/ate/token.
   #    Push to ${IMAGE_REGISTRY}/ateapi-http-bridge:latest or set ATEAPI_HTTP_BRIDGE_IMAGE.
   ```

### Deploy & Reproduce

When invoking Part 1 (`--with-base` or `deploy` without `--overlay-only`), `FRONTEND` is required (`adk-web`, `kagent`, or `librechat`, with no default):

```bash
# Preview Part 2 cross-plane manifests standalone (works without Part 1 checked out)
./deploy/deploy.sh --dry-run

# Preview full stacked Part 1 + Part 2 manifests (explicit --frontend required)
./deploy/deploy.sh --base-dir ../always-on-sandboxed-agent --with-base --frontend adk-web --dry-run

# Deploy Part 1 base (adk-web | kagent | librechat) + Part 2 overlay
export IMAGE_REGISTRY="your-registry.example.com/your-project/llmd-demos"
export NAMESPACE="llm-d-agent-substrate"
export TRACELAB_DATASET_FILE="/path/to/replay_sessions.jsonl"
make -C demos/cross-plane-always-on-agent deploy FRONTEND=adk-web

# Or layer ONLY Part 2 onto an already-running Part 1 namespace (no FRONTEND needed)
make -C demos/cross-plane-always-on-agent deploy-overlay

# Optional: reproduce the live fixed-capacity sweep (inside cluster bench-driver)
make -C demos/cross-plane-always-on-agent benchmark

# Optional: reproduce the offline 100-session TraceLab v0.0.2 ablation
DATASET_PATH=/path/to/replay_sessions.jsonl python3 bench/run_tracelab_ablation.py
uv run --with matplotlib python3 bench/generate_charts.py

# Optional: run live CPO E2E microbenchmark against an allowlisted cluster CPO
# (--atespace formats X-Actor-Name as <atespace>/<actor>; --model defaults to Qwen/Qwen3-32B;
# note: plane_a_enabled=true against a live ateapi-http bridge expects pre-created actors or mock/loopback ateapi-http)
python3 bench/cpo_e2e_bench.py --cpo-url http://127.0.0.1:8085 --cpo-admin-url http://127.0.0.1:9090 --atespace "${INTERACTIVE_ATESPACE:-agent-hermes-interactive}" --model "${MODEL_NAME:-Qwen/Qwen3-32B}"
```

Import `deploy/observability/grafana-cross-plane-dashboard.json` into Grafana (**Dashboards -> Import -> Upload dashboard JSON file**, selecting your Prometheus datasource) for combined Plane A and Plane B observability.

## Architecture

1. **Part 1 Interactive Front Door (`../always-on-sandboxed-agent/`):** Symmetric frontends (**Google ADK Web**, **kagent**, or **LibreChat (MIT)**), headless `session-router`, Agent Substrate SPIFFE mTLS ingress, and `IdleSuspender`.
2. **Router Predictor Proxy (`router-plugin/`):** Standalone Go proxy implementing `llm-d-router`-shaped `PreRequest` (`E[T_llm]`) and `ResponseComplete` (`E[T_tool]`) hooks via `../../shared/go/tracelab`, plus `vLLM` KV offload gating and proactive `max_tokens=1` prewarm.
3. **Shared Cross-Plane Orchestrator (`xplane`, `deploy/02-cpo.yaml`):** Topology 1 replay orchestrator coordinating Plane A `SuspendActor`/`ResumeActor` and Plane B `SessionControlAPI` archive/prefetch.
4. **In-Actor Retry Hook (`actor-shim/cpo_retry_hook.py`):** Thin `httpx`/`aiohttp` transport wrapper inside unmodified coding harnesses that stamps deterministic `X-Agent-Call-Id` headers and replays transparently after mid-LLM suspend disconnects or `503 X-CPO-Suspended: true`.

![Single-Actor Mid-LLM Suspension, Replay, and Mid-Tool KV Offload Sequence](docs/images/mid_llm_suspend_sequence.png)

## Cleanup

Remove the Part 2 cross-plane workloads (`router-predictor-proxy`, `cpo`, and `tracelab-replay-dataset`) from your namespace:

```bash
make -C demos/cross-plane-always-on-agent teardown

# To also tear down Part 1 base workloads (requires --frontend):
./deploy/deploy.sh --base-dir ../always-on-sandboxed-agent --with-base --frontend adk-web --teardown
```
