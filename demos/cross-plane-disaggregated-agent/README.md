# Cross-Plane Disaggregated Agent Optimization

> **Status:** Experimental | **Capabilities:** `predicted-latency-routing`, `precise-prefix-cache-routing`, `tiered-prefix-cache`, `session-aware-routing`, `agentic-api`, `pod-snapshot` | **Modes:** Live Cluster (Reference Environment)

Cross-plane optimization services (`infer-gateway/`, `tool-executor/`, `exec-actor/` importing `../../shared/go/tracelab`), `xplane` `O1`-`O4` overlay, and live GKE fixed-capacity benchmark suite layered on top of **`demos/disaggregated-coding-agent/`** (Topology 2 Part 1, which stays zero-custom-Go). Using `xplane` in-band HTTP `202` headers and callbacks (`O1`-`O4`), it coordinates Agent Substrate gVisor sandboxes and `llm-d` (`vLLM` via `llm-d-router`) to triple concurrent session density (**4 -> 12 sessions** on a fixed 4-slot gVisor pool), multiply user throughput by **4.91x to 5.15x**, and slash actor wake wait by **93%** at 1x-2x load. `O4` verifies the cross-plane KV offload/prefetch control path (**12/24/37** prefetches across `N=4/8/12`, **0** errors); at `N<=12` on `8x A100`, GPU HBM does not evict (`kv_offload_cpu_to_gpu_bytes == 0`), so real DRAM-reload gains require KV pressure exceeding GPU HBM.

![Live GKE Topology 2 Fixed-Capacity Sweep](docs/images/live_gke_topo2_capacity_sweep.png)

![Live GKE Topology 2 Latency and Cross-Plane Telemetry](docs/images/live_gke_topo2_latency_and_planes.png)

## Overview

- **Clean separation from Part 1 (zero duplicated base stack):** Part 1 (`../disaggregated-coding-agent/`) owns only declarative frontends (`adk-web`, `kagent`, `librechat`), `local-harness/` configs, and `${NAMESPACE}` (zero Go services, relying on upstream `ate-env` WorkerPool). Part 2 owns all custom Go cross-plane optimization services (`exec-actor/`, `tool-executor/`, `infer-gateway/` consuming `../../shared/go/tracelab`), the fixed 4-slot `topo2-gvisor-pool` (`workload: ${ATESPACE}`), `topo2-stateless-pool`, `xplane` `O1`-`O4` deployment manifests, and `bench/`:
  - **`O1` (Mid-LLM Actor Suspend):** When `infer-gateway` returns `202 Accepted` with `X-LLM-Wait-Estimate-Ms >= 500`, `xplane` suspends the idle gVisor actor via `tool-executor` -> `ateapi-http-bridge`, freeing its slot immediately.
  - **`O2` (SSE Frame-1 Pre-Warm):** `infer-gateway` streams `llm-d` SSE chunks and fires `/v1/callbacks/frame1` on the first `delta.tool_calls` token so `xplane` overlaps stateful actor wake with the decode tail.
  - **`O3` (Stateless Tool Pod Pool, `topo2-stateless-pool`):** Routes stateless tools (`WebSearch`, `WebFetch`, `TodoWrite`, `AskUserQuestion`, `update_plan`) directly to lightweight Kubernetes pods (`exec-actor --mode=stateless`) with zero gVisor wake.
  - **`O4` (Mid-Tool KV Archive & Proactive Prefetch):** On `202 Accepted` with `X-Tool-Wait-Estimate-Ms >= 1500`, `xplane` drives `POST /v1alpha/sessions/{id}/archive` and proactive `max_tokens=1` `prefetch` calls through `infer-gateway` to `vLLM`.
  - **Optional Symmetric AI Model Gateway (`--ai-gateway none|kong|litellm`):** Pass `--ai-gateway kong` or `--ai-gateway litellm` (with optional `--deploy-ai-gateway` and `AI_GATEWAY_API_KEY`) to point `infer-gateway`'s `--direct-stream-url` at Kong AI Gateway (`:80`) or LiteLLM Proxy (`:4000`) in front of `agent-substrate-epp` (`xplane -> infer-gateway -> AI Gateway -> agent-substrate-epp`). `infer-gateway` forwards `Authorization` and `apikey` headers alongside `X-Session-Id` on synchronous completions, async SSE streams, and `O4` KV prefetch requests so Kong `key-auth`/`bearer-to-apikey` and LiteLLM virtual keys work end-to-end (see [`../../shared/docs/ai-gateway-guide.md`](../../shared/docs/ai-gateway-guide.md)).
- **Upstream guides & repos:**
  - [Shared Upstream Prerequisites](../../shared/docs/upstream-prerequisites.md)
  - [Shared AI Model Gateway Integration Guide (`Kong` & `LiteLLM`)](../../shared/docs/ai-gateway-guide.md)
  - [Kong AI Gateway + `llm-d` Integration Guide](https://llm-d.ai/docs/operations/integrations/kong) & [LiteLLM Proxy + `llm-d` Integration Guide](https://llm-d.ai/docs/operations/integrations/litellm)
  - [Agent Substrate (`llm-d`)](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate) ([modelserver](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver), [router](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router))
  - [Agent Substrate Core (`agent-substrate/substrate`)](https://github.com/agent-substrate/substrate), [GKE Substrate (`ai-on-gke/substrate-gke`)](https://github.com/ai-on-gke/substrate-gke), & [Agent Substrate Environment (`agent-substrate/env`)](https://github.com/agent-substrate/env)
  - [Predicted Latency Routing](https://github.com/llm-d/llm-d/tree/main/guides/predicted-latency-routing), [Precise Prefix Cache Routing](https://github.com/llm-d/llm-d/tree/main/guides/precise-prefix-cache-routing), & [Tiered Prefix Cache](https://github.com/llm-d/llm-d/tree/main/guides/tiered-prefix-cache)

## Repository Structure

| Path | Role | Scope |
| :--- | :--- | :--- |
| `Makefile`, `demo.yaml`, `OWNERS`, `README.md`, `go.mod` | Demo metadata, Go module (`replace => ../../shared/go/tracelab`), verification, and benchmark docs | Demo metadata |
| `../disaggregated-coding-agent/` | Reused Part 1 base (`adk-web`, `kagent`, `librechat` frontends and `${NAMESPACE}`), invoked with `--frontend` | Part 1 base (reused) |
| `exec-actor/` | Go HTTP tool server (`--mode=actor` inside gVisor sandboxes and `--mode=stateless` for `O3`) + repo-root `Dockerfile` | Part 2 overlay |
| `tool-executor/` | Async Go tool executor dispatching stateful calls over SPIFFE mTLS (`atenet-router`), `O3` stateless bypass, and `O1` bridge suspend | Part 2 overlay |
| `infer-gateway/` | Go inference adapter for `/v1/chat/completions`, async `/v1/inference/background`, `O2` Frame-1 callbacks, `O4` KV prefetch, and `Authorization`/`apikey` forwarding to optional AI Model Gateways | Part 2 overlay |
| `deploy/00-pools-and-bench-driver.yaml` | Fixed 4-slot `topo2-gvisor-pool` (`workload: ${ATESPACE}`), `topo2-stateless-pool`, and SPIFFE mTLS `bench-driver` | Part 2 overlay |
| `deploy/01-xplane-o1-o4-overlay.yaml` | `infer-gateway`, `tool-executor`, `xplane` (`ateapi-http-bridge` + `xplane`), and `ConfigMap/xplane-o1-o4-arms` | Part 2 overlay |
| `deploy/deploy.sh` | Unified deploy/dry-run/teardown CLI (`--base-dir`, `--frontend`, `--ai-gateway`, `--ai-gateway-namespace`, `--deploy-ai-gateway`, `--with-base`, `--overlay-only`, `--patch-atenet-router`) | Part 2 overlay |
| `bench/`, `docs/images/` | 12-cell GKE benchmark runner, `bench/Dockerfile` (`topo2-bench-driver`), `unittest` suite, measured JSON (`bench/results/`), chart generator, and PNGs (`docs/images/`) | Benchmarks & docs |
| `data/replay_sessions.jsonl` | Sanitized sample TraceLab v0.0.2 replay corpus mounted into `ConfigMap/tracelab-replay-dataset` by default | Part 2 overlay |
| `../../shared/deploy/lib.sh` | Shared `require_frontend`, `normalize_image_registry`, `render_template`, `sync_tracelab_configmap`, and AI gateway (`validate_ai_gateway`, `ai_gateway_upstream_url`, `deploy_ai_gateway`, `teardown_ai_gateway`) helpers | Shared (`../../shared/`) |
| `../../shared/ai-gateway/kong/` | Shared Kong AI Gateway (`kong/ingress v0.24.0`) Gateway API, `ai-proxy`, `bearer-to-apikey`, `key-auth`, and `rate-limiting` manifests | Shared (`../../shared/`) |
| `../../shared/ai-gateway/litellm/` | Shared LiteLLM Proxy (`litellm-helm 1.94.1`) values with header forwarding plus PostgreSQL `16` and Redis `7.4-alpine` manifests | Shared (`../../shared/`) |
| `../../shared/go/tracelab/` | Shared TraceLab v0.0.2 JSONL loader, analytical LLM model, tool classifier, and quantile estimator | Shared (`../../shared/`) |
| `../../shared/docs/ai-gateway-guide.md` | Symmetric Kong AI Gateway and LiteLLM Proxy integration guide in front of `llm-d` | Shared (`../../shared/`) |
| `../../shared/docs/upstream-prerequisites.md` | Canonical upstream `llm-d`, `substrate`, `substrate-gke`, and `ate-env` setup guide | Shared (`../../shared/`) |

## Live Cluster Deployment & Reference Environment

| Field | Reference Environment |
| :--- | :--- |
| Platform | GKE 1.32+ with Agent Substrate (fixed 4-slot `ateworker-gvisor` pool), `llm-d-router`, and `xplane` |
| Accelerators | 8x NVIDIA A100-SXM4-40GB GPUs (`2x TP=4` replicas) |
| Serving Engine | `vLLM v0.31.0` (`OffloadingConnector`, Host-DRAM KV offload) |
| Model | `Qwen/Qwen3-32B` |

> **Upstream recipe vs. recorded benchmark hardware:** New deployments should reference the upstream [`guides/agent-substrate/modelserver`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver) (`Qwen/Qwen3-32B`, `2x TP=2` H100/A100-80GB default with `OffloadingConnector` Host-DRAM offload; optional TPU v7x GKE overlay) and [`guides/agent-substrate/router`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router) (`agent-substrate.values.yaml`, exposing `http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80/v1`, matching `deploy/deploy.sh`'s default `EPP_URL`) with zero duplicated YAMLs. The Reference Environment above records the `8x NVIDIA A100-SXM4-40GB` (`2x TP=4`, `vLLM v0.31.0`) hardware used to capture `bench/results/live_gke_topo2_results.json`.

### Prerequisites

1. Follow [`../../shared/docs/upstream-prerequisites.md`](../../shared/docs/upstream-prerequisites.md) to deploy the upstream `llm-d` `agent-substrate` [modelserver](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver) and [router](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router) recipes (`EPP_URL` defaults to `http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80`), plus Agent Substrate (`ate-api`, `atenet-router`, `atelet`).
2. Authorize `tool-executor` and `bench-driver` SPIFFE IDs on `atenet-router` using upstream `ate-setup --ingress-allowed-spiffe-ids` from [`ai-on-gke/substrate-gke`](https://github.com/ai-on-gke/substrate-gke):
   ```bash
   --ingress-allowed-spiffe-ids="spiffe://cluster.local/ns/${NAMESPACE}/sa/tool-executor,spiffe://cluster.local/ns/${NAMESPACE}/sa/bench-driver"
   ```
   (Or pass `--patch-atenet-router` to `deploy/deploy.sh` as an explicit opt-in to patch `ate-system/deploy/atenet-router` directly.)
3. **TraceLab dataset (`TRACELAB_DATASET_FILE`):** `deploy/deploy.sh` defaults `TRACELAB_DATASET_FILE` to the bundled sample [`data/replay_sessions.jsonl`](data/replay_sessions.jsonl). To override with a larger TraceLab v0.0.2 corpus, set `TRACELAB_DATASET_FILE=/path/to/replay_sessions.jsonl` (or `.jsonl.gz`, compressed `<= 700000` bytes) or pre-create `ConfigMap/tracelab-replay-dataset` in `${NAMESPACE}`; `sync_tracelab_configmap` fails hard if the file is missing or exceeds 700 KB.
4. **Container images (4 built from this repo + 2 companion images):**
   - **Built & pushed automatically by `deploy/deploy.sh`** (unless `--skip-build` is passed; manual build context is the **repository root** `llm-d-demos/`):
     - `EXEC_ACTOR_IMAGE` (`${IMAGE_REGISTRY}/topo2-exec-actor:${IMAGE_TAG}`, from `exec-actor/Dockerfile`; `deploy/deploy.sh` resolves its `@sha256` digest via `docker inspect` for `ActorTemplate`)
     - `TOOL_EXECUTOR_IMAGE` (`${IMAGE_REGISTRY}/topo2-tool-executor:${IMAGE_TAG}`, from `tool-executor/Dockerfile`)
     - `INFER_GATEWAY_IMAGE` (`${IMAGE_REGISTRY}/topo2-infer-gateway:${IMAGE_TAG}`, from `infer-gateway/Dockerfile`)
     - `BENCH_DRIVER_IMAGE` (`${IMAGE_REGISTRY}/topo2-bench-driver:${IMAGE_TAG}`, from `bench/Dockerfile`)
   - **Companion images to supply in `${IMAGE_REGISTRY}`** (or override via env vars before running `deploy/deploy.sh`):
     - `XPLANE_IMAGE` (default `${IMAGE_REGISTRY}/xplane:${XPLANE_TAG}`, with `XPLANE_TAG` defaulting to `v0.1.0`): cross-plane orchestrator image supporting `--infer-mode=async-gateway`, `--actor-backend=tool-executor`, `--kv-backend=session-control`, `--addr=:8080`, `--admin-addr=:9090`, and `--o1-actor-suspend`..`--o6-session-kv-prewarm`.
     - `ATEAPI_BRIDGE_IMAGE` (default `${IMAGE_REGISTRY}/ateapi-http-bridge:${IMAGE_TAG}`): Agent Substrate HTTP-to-gRPC bridge sidecar listening on `--addr=:8089`, forwarding `POST /v1/atespaces/{as}/actors/{name}/{suspend,resume}` to `--endpoint=${ATE_API_ENDPOINT}` (`api.ate-system.svc:443`) using `--token-file=/var/run/ate/token`, and serving `GET /healthz`.
5. When deploying with Part 1 base (`make deploy`), ensure `demos/disaggregated-coding-agent/` is present at `../disaggregated-coding-agent` (override with `BASE_DIR=/path/to/disaggregated-coding-agent`) and pass `FRONTEND=<adk-web|kagent|librechat>` explicitly (no default). For Part 2 standalone, use `make deploy-overlay` (`--overlay-only`).
6. Configure `CLUSTER_NAME`, `IMAGE_REGISTRY`, and `NAMESPACE` (defaults to `topo2-agent`):
   ```bash
   export CLUSTER_NAME="your-gke-cluster"
   export IMAGE_REGISTRY="your-registry.example.com/your-project/llmd-demos"
   export NAMESPACE="topo2-agent"
   ```

### Deploy Overlay & Run Benchmark

```bash
# Preview Part 2 manifests offline (direct or via Kong/LiteLLM; no --frontend needed for standalone)
./demos/cross-plane-disaggregated-agent/deploy/deploy.sh --dry-run
./demos/cross-plane-disaggregated-agent/deploy/deploy.sh --ai-gateway kong --dry-run
./demos/cross-plane-disaggregated-agent/deploy/deploy.sh --ai-gateway litellm --dry-run

# Preview stacked Part 1 + Part 2 manifests offline (explicit --frontend required)
./demos/cross-plane-disaggregated-agent/deploy/deploy.sh --with-base --frontend adk-web --dry-run
./demos/cross-plane-disaggregated-agent/deploy/deploy.sh --with-base --frontend adk-web --ai-gateway kong --dry-run

# Deploy Part 1 base + Part 2 Go services, O1-O4 overlay, pools & bench-driver
make -C demos/cross-plane-disaggregated-agent deploy FRONTEND=adk-web

# Or deploy Part 2 overlay standalone (no Part 1 base or FRONTEND required)
make -C demos/cross-plane-disaggregated-agent deploy-overlay

# Optional: route xplane -> infer-gateway -> Kong or LiteLLM -> agent-substrate-epp
# export AI_GATEWAY_API_KEY="$(openssl rand -hex 24)"
# make -C demos/cross-plane-disaggregated-agent deploy-overlay AI_GATEWAY=kong DEPLOY_AI_GATEWAY=true
# export LITELLM_DB_PASSWORD="$(openssl rand -hex 24)"
# make -C demos/cross-plane-disaggregated-agent deploy FRONTEND=adk-web AI_GATEWAY=litellm DEPLOY_AI_GATEWAY=true

# Run the live 12-cell fixed-capacity benchmark inside bench-driver
# Option A: via Makefile (copies kubectl-ate and run_live_gke_topo2_bench.py into bench-driver and runs via kubectl exec)
make -C demos/cross-plane-disaggregated-agent benchmark NAMESPACE="${NAMESPACE}" VLLM_POD_IPS="<vllm-pod-ip-1>,<vllm-pod-ip-2>"

# Option B: manual kubectl cp + kubectl exec inside bench-driver
POD=$(kubectl -n "${NAMESPACE}" get pod -l app=bench-driver -o jsonpath='{.items[0].metadata.name}')
kubectl -n "${NAMESPACE}" cp "$(command -v kubectl-ate)" "${POD}:/tmp/kubectl-ate"
kubectl -n "${NAMESPACE}" cp demos/cross-plane-disaggregated-agent/bench/run_live_gke_topo2_bench.py \
  "${POD}:/tmp/run_live_gke_topo2_bench.py"
kubectl -n "${NAMESPACE}" exec "${POD}" -- \
  python3 /tmp/run_live_gke_topo2_bench.py \
  --vllm-ips "<vllm-pod-ip-1>,<vllm-pod-ip-2>" \
  --output /tmp/live_gke_topo2_results.json
```

> **Note:** `run_live_gke_topo2_bench.py` skips the legacy Pub/Sub check by default (`--skip-pubsub-check`) because `infer-gateway` only supports `direct-stream`. Set `KUBECTL_ATE_BIN` in the `bench-driver` environment (default `/tmp/kubectl-ate`) if `kubectl-ate` is copied to a different path inside the pod.

### Measured 12-Cell Fixed-Capacity Results (`bench/results/live_gke_topo2_results.json`)

Evaluated on a fixed 4-slot `topo2-gvisor-pool` (`peak_running_actors == 4` and `control_errors_fail_open == 0` in all 12 cells):

| N | Arm | Sessions | Turns | Throughput (turns/min) | Turn p50 (ms) | Wake p50 (ms) | vLLM TTFT p50 (ms) | Prefix Hit (%) | Suspends | Frame-1 / O3 Skips | O4 Prefetches |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | `baseline` | 4/4 | 12/12 | 19.90 | 10,875.2 | 6.19 | 200.00 | 73.5% | 0 | 0 / 0 | 0 |
| 4 | `o1_suspend` | 4/4 | 12/12 | 21.73 | 10,658.1 | 96.15 | 195.45 | 73.5% | 16 | 0 / 0 | 0 |
| 4 | `o1_o2_o3_frame1_stateless` | 4/4 | 12/12 | 19.39 | **9,042.9** | 6.63 | 200.00 | 73.5% | 16 | 12 / 4 | 0 |
| 4 | `full_cross_plane` | 4/4 | 12/12 | **23.02** | 9,956.2 | **6.46** | **188.64** | **84.6%** | 16 | 12 / 4 | 12 |
| 8 | `baseline` | 4/8 | 12/24 | 7.41 | 10,830.4 | 7.72 | 225.00 | 59.1% | 0 | 0 / 0 | 0 |
| 8 | `o1_suspend` | **8/8** | **24/24** | 28.83 | 11,810.0 | 110.16 | 220.00 | 73.5% | 32 | 0 / 0 | 0 |
| 8 | `o1_o2_o3_frame1_stateless` | **8/8** | **24/24** | 26.90 | 12,759.8 | **7.69** | 200.00 | 73.5% | 32 | 23 / 8 | 0 |
| 8 | `full_cross_plane` | **8/8** | **24/24** | **28.84** | 13,119.5 | 54.16 | **192.86** | **84.6%** | 32 | 22 / 8 | 24 |
| 12 | `baseline` | 4/12 | 12/36 | 6.73 | 15,305.1 | 6.19 | 250.00 | 49.4% | 0 | 0 / 0 | 0 |
| 12 | `o1_suspend` | **12/12** | **36/36** | **34.66** | **13,924.2** | 107.44 | 202.86 | 73.5% | 48 | 0 / 0 | 0 |
| 12 | `o1_o2_o3_frame1_stateless` | **12/12** | **36/36** | 32.52 | 14,666.2 | 167.71 | 202.86 | 73.6% | 48 | 33 / 12 | 0 |
| 12 | `full_cross_plane` | **12/12** | **36/36** | 33.04 | 15,808.6 | 140.93 | **200.40** | **85.0%** | 48 | 36 / 12 | 37 |

> **Note:** In `full_cross_plane`, `O4` executes `12/24/37` KV offload/prefetch round-trips with `0` control errors; at `N<=12` on `8x A100` (`40 GB` HBM per GPU), HBM does not evict (`kv_offload_cpu_to_gpu_bytes == 0`), so real DRAM-reload gains require KV pressure exceeding GPU HBM.

## Cleanup

```bash
# Remove Part 2 overlay resources only (no FRONTEND needed)
make -C demos/cross-plane-disaggregated-agent teardown

# Remove both Part 2 and Part 1 base resources
./demos/cross-plane-disaggregated-agent/deploy/deploy.sh --teardown --with-base --frontend adk-web
```
