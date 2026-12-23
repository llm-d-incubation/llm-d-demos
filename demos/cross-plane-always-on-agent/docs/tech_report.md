# Cross-Plane Always-On Sandboxed Agents: Technical Report

**Date**: 2026-12-22  
**Demo Directory**: `demos/cross-plane-always-on-agent/` (delta overlay on `demos/always-on-sandboxed-agent/`)  
**Design Context**: Co-located (Topology 1) realization of the `llm-d` / Agent Substrate cross-plane co-design architecture for unmodified off-the-shelf agent harnesses (Hermes Agent, OpenCode) [[18]](#ref-18) [[20]](#ref-20)  
**Primary Evaluation**: 100% Real Live GKE Phase 2 Fixed-Capacity Concurrent-Session Benchmark on `gke-reference-cluster` (`europe-west4-a`, `xplane-bench-pool`, 4 fixed gVisor actor slots + `2x gpu-vllm-decode`, `4x NVIDIA H100 80GB HBM3` (`2x TP=2`), `Qwen/Qwen3-32B`, `vLLM v0.34.0` `OffloadingConnector` `300 GiB` Host-DRAM per pod, 6 cells across `Concurrency = 4, 8, 12`, single-container `xplane` `ateapi-grpc` + `frame1` + `--unconditional-suspend`, zero sidecars, zero predictor proxy, zero mocks) [[5]](#ref-5)  
**Complementary Offline Analysis**: Deterministic trace-driven replay of UW-SyFI/TraceLab `v0.0.2` (`replay_sessions.jsonl`, 100 held-out test sessions, 2,330 rounds, 3,269 tool calls) for HBM-constrained oracle-ceiling and sensitivity sweeps [[1]](#ref-1) [[3]](#ref-3)  
**Citations**: Bracketed numbers link to [References](#references), which list exact paths, JSON keys, commit SHAs, and provenance labels.

---

## 1. Executive Summary (TL;DR)

**Verdict (100% Real Live GKE Phase 2 Fixed-Capacity Benchmark)**: On a live GKE cluster (`gke-reference-cluster`) with a fixed 4-slot Agent Substrate gVisor pool (`xplane-bench-pool`: `2` worker replicas x `4 vCPU / 8,448 MiB`; `2,000 mCPU / 4 GiB` per actor) backed by `4x NVIDIA H100 80GB HBM3` (`2x TP=2` replicas on `a3-highgpu-4g`) running `Qwen/Qwen3-32B` on `vLLM v0.34.0` with `300 GiB` Host-DRAM `OffloadingConnector` per pod (zero mocks, zero stubs), our single-container Phase 2 `xplane` orchestrator (`--actor-backend=ateapi-grpc --prewarm-mode=frame1 --unconditional-suspend --in-actor-replay=true` pointing directly at `agent-substrate-epp:80`, with zero `ateapi-http-bridge` sidecar and zero `router-predictor-proxy`) breaks the 4-slot hard concurrency cap [[5]](#ref-5):

- **3x fixed-pool oversubscription (`Concurrency = 12` on 4 slots)**: Without cross-plane suspension, `baseline` fails admission with live Agent Substrate `HTTP 503` (`turn_1:no_worker_room_503`), dropping `4/12` sessions (`66.7%` completion, `24/36` turns). `cross_plane_optimized` completes **12/12 (`100.0%`)** sessions (`36/36` turns, **`+50.0%` completed turns**, `0` errors) while keeping `peak_running_actors <= 4` and replaying `19/19` suspended LLM calls with zero duplicate upstream inference (`vllm:time_to_first_token_seconds_count == xplane.direct_sync_requests == 57`) [[5]](#ref-5).
- **2x fixed-pool oversubscription (`Concurrency = 8` on 4 slots)**: `cross_plane_optimized` cuts total wall time by **`-13.8%`** (`41.16 s -> 35.48 s`), cuts client p90 turn latency by **`-36.7%`** (`26,323.55 ms -> 16,667.11 ms`), lifts output token throughput by **`+21.2%`** (`95.60 -> 115.87 tok/s`) and user turns/min by **`+16.0%`** (`34.99 -> 40.59`), and cuts vLLM TTFT p50 from `87.14 ms` to `72.00 ms` [[5]](#ref-5).
- **At-capacity (`Concurrency = 4` on 4 slots)**: `cross_plane_optimized` cuts mean active running actors by **`-61.2%`** (`3.38 -> 1.31`) with `21/21` (`100%`) replay hits and only `+40.25 ms` (`+0.58%`) p50 turn latency delta (`6,920.14 -> 6,960.39 ms`, within single-run variance) [[5]](#ref-5).
- **Split circuit breakers & zero synthetic prewarm inflation proved live**: Across all 6 cells, `vllm:time_to_first_token_seconds_count == xplane.direct_sync_requests`, `vllm:prompt_tokens_total == client_prompt_tokens`, and `vllm:generation_tokens_total == client_completion_tokens` with exact 1:1 equality (matching `78.4%` vs. `77.8%` prefix-cache hit rates under oversubscription). Under `Concurrency = 8` and `Concurrency = 12`, `ateapi-grpc` `ResumeActor` saw `8` and `12` pool-full `ResourceExhausted` responses, yet `suspend_breaker_open_transitions = 0`, `resume_breaker_open_transitions = 0`, and `control_errors_fail_open = 0` across all 6 cells [[5]](#ref-5) [[8]](#ref-8).
- **Live AX `hermes-ax-cpo` + `cpo_retry_hook.py` validation**: End-to-end validation on live GKE AX (`CONTROLLER=ax`, `cpo-egress` Gateway, `hermes-ax` template, `cpo_retry_hook.py` with `socket.gethostname()` actor-name fallback) recorded **`27/27` streamed SSE requests**, **`10` mid-LLM suspends**, **`9/9` replay hits**, and **`0` errors**.
- **H100 KV cache residency & honest scope notes**: Peak HBM KV cache usage reached `35.44%` at `Concurrency = 12` (`55.67 GB` asynchronously mirrored GPU->CPU into the `300 GiB` DRAM tier; `0` CPU->GPU reloads needed because HBM stayed well below eviction). This live sweep is a single run per cell (`1` run x `6` cells); the benchmark driver actor uses `stream: false` (exercising demand-wake fallback), while live AX Hermes exercises streaming SSE Frame-1 wake.

**Complementary Offline Oracle-Ceiling & Sensitivity Analysis**: Because the `4x H100` (`320 GiB` HBM) pool does not reach HBM eviction pressure at `Concurrency <= 12`, we complement the live GKE benchmark with a deterministic 100-session TraceLab `v0.0.2` trace-driven replay (`2,330` rounds, `3,269` tool calls) under HBM-constrained (`80 GiB/replica`) and GKE gRPC (`64 ms / 293 ms`) physics [[3]](#ref-3) [[10]](#ref-10). At default thresholds (`500 / 1500 ms`), Combined frees **38.80% of Actor vCPU-seconds** and **14.71% of total GPU HBM GiB-seconds** (**59.95% of tool-idle HBM**, **1.172x** effective KV concurrency) at **+1.696% net turn latency overhead**. SSE Frame-1 streaming wake lowers combined overhead to **+0.761%** (`40.33%` Actor vCPU saved, `83.65%` prewarm hit rate), demand wake captures **67.84%** Actor vCPU (**99.99% of Oracle**) at **+2.116%**, and lowering the Plane B offload threshold to `500 ms` lifts HBM savings to **19.32% total** (**78.77% tool-idle**, **90.35% of Oracle**) at **+0.794%** Plane B overhead [[3]](#ref-3).

> [!IMPORTANT]
> **Measurement Scope**: Section 4 reports **100% live GKE Phase 2 end-to-end measurements** (`bench/results/live_gke_capacity_results.json`, zero mocks, zero stubs) across real Agent Substrate gVisor actors, single-container Phase 2 `xplane` (`ateapi-grpc` + `frame1` + `--unconditional-suspend`), real upstream `agent-substrate-epp`, and real `2x gpu-vllm-decode` (`4x H100 80GB`, `2x TP=2`, `Qwen/Qwen3-32B`, `vLLM v0.34.0`) [[5]](#ref-5). Section 5 reports a **complementary offline trace-driven replay** of UW-SyFI/TraceLab `v0.0.2` (`bench/results/ablation_results.json`) parameterized by reported GKE lifecycle constants [[10]](#ref-10) and modeled vLLM/H200 timing and transfer constants [[11]](#ref-11) [[12]](#ref-12) to evaluate HBM-constrained oracle ceilings, prewarm policies, and threshold sensitivity.

### Headline Live GKE Phase 2 Fixed-Capacity Sweep (`4` Fixed Actor Slots + `4x H100 80GB Qwen3-32B`, `vLLM v0.34.0`, Zero Mocks)

| Concurrency | Arm | Sessions | Turns | Wall (s) | Turns/min | Out tok/s | Turn p50 / p90 (ms) | vLLM TTFT p50 / p90 (ms) | Mean Run / Peak Susp |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | `baseline` | 4/4 (100.0%) | 12/12 | 26.22 | 27.46 | 89.35 | 6,920.1 / 11,230.5 | 83.33 / 2,350.0 | 3.38 / 3 |
| 4 | `cross_plane_optimized` | 4/4 (100.0%) | 12/12 | 26.97 | 26.70 | 82.32 | 6,960.4 / 11,346.5 | 76.67 / 2,425.0 | **1.31** / 4 |
| 8 | `baseline` | 8/8 (100.0%) | 24/24 | 41.16 | 34.99 | 95.60 | 6,332.7 / 26,323.6 | 87.14 / 2,075.0 | 3.25 / 7 |
| 8 | `cross_plane_optimized` | 8/8 (100.0%) | 24/24 | **35.48** | **40.59** | **115.87** | 6,500.2 / **16,667.1** | **72.00** / 2,050.0 | **2.65** / 8 |
| 12 | `baseline` | 8/12 (66.7%) | 24/36 | 35.45 | 40.62 | 111.06 | 6,356.1 / 17,930.1 | 72.35 / 1,945.0 | 3.53 / 11 |
| 12 | `cross_plane_optimized` | **12/12 (100.0%)** | **36/36** | 52.84 | **40.88** | **114.99** | 6,486.2 / 27,153.2 | 74.00 / 2,350.0 | **2.65** / 12 |

*Source: `bench/results/live_gke_capacity_results.json` (`cells[*]`, recorded `2026-12-22T04:42:28Z`, single sweep `1` run per cell) [[5]](#ref-5). All `4` failed sessions in `Concurrency = 12` `baseline` failed with live Agent Substrate `turn_1:no_worker_room_503`. All `6` cells finished with `cleanup_errors = []` and `peak_running_actors = 4`.*

### Co-Located Topology & Shared `xplane` Coordination Decision

The `llm-d` / Agent Substrate cross-plane co-design discussion and `xplane` architecture specification define the dual-plane cross-plane orchestrator (`xplane`) around disaggregated async inference (`POST /v1/inference/background`, GCP Pub/Sub callbacks) and separate tool execution services [[8]](#ref-8) [[18]](#ref-18) [[20]](#ref-20). This POC implements the **co-located (Topology 1)** variant for **unmodified off-the-shelf agent harnesses** (Hermes Agent and OpenCode) that run inside a checkpointed gVisor sandbox and issue synchronous OpenAI-compatible `POST /v1/chat/completions` calls. Instead of maintaining two forks, both topologies live inside one shared orchestrator:

- **Reuse of single-container Phase 2 `xplane` in Topology 1 mode**: We run shared `xplane` (`commit b476628`) as a single container (`--infer-mode=direct-sync --in-actor-replay=true --actor-backend=ateapi-grpc --prewarm-mode=frame1 --unconditional-suspend --admin-addr=:9090`) directly in front of `agent-substrate-epp:80`. Phase 2 eliminates both the `ateapi-http-bridge` sidecar and the default `router-predictor-proxy` dependency while keeping `pkg/replay/store.go`, detached upstream LLM goroutines (`pkg/cpo/topo1_flow.go`), streaming SSE Frame-1 detection, split suspend/resume circuit breakers exempting `ResourceExhausted`, and optional `session-control` adapters (`--with-router-predictor`) [[8]](#ref-8).
- **Strict contract alignment**: Shared `xplane` and optional `router-plugin` preserve the cross-plane co-design advisory HTTP header contract (`X-LLM-Wait-Estimate-Ms`, `X-LLM-Queue-Depth`, `X-Tool-Wait-Estimate-Ms`, `X-Agent-Session-Id`) and session lifecycle state API (`POST /v1/sessions/{id}/state` accepting `open`, `idle`, and `archive`; terminal `delete` is admin-only via `DELETE /v1alpha/sessions/{id}` and returns `403` on the data plane; `KVTier` values are `HBM`, `DRAM`, `G3`, `EVICTED`) [[8]](#ref-8) [[20]](#ref-20).

---

## 2. Problem & Single-Actor Suspension Analysis

### The Dual-Plane Resource Mismatch

Long-horizon coding agents alternate between two mutually exclusive execution phases on every turn:

1. **LLM generation phase (Actor idle, GPU active)**: On the 100 held-out TraceLab `v0.0.2` sessions (`2,330` rounds), modeled LLM turns (trace token counts mapped through the Section 5 timing model) have a median latency of `6,178.97 ms`, p90 of `24,955.07 ms`, and mean of `12,778.80 ms` (`29,774.61 s` total) [[6]](#ref-6) [[19]](#ref-19). During this entire window, the sandboxed actor (`2 vCPU`, `4 GiB RAM`) blocks waiting on HTTP bytes. On a fixed-capacity pool, idle waiting actors also hold hard worker slots and trigger `HTTP 503` admission failures for newly arriving sessions [[5]](#ref-5).
2. **Tool execution phase (Actor active, GPU HBM idle)**: Across the 200-session replay corpus (`5,080` rounds), median per-round context length is `58,615` tokens (`p90 = 134,440`, `max = 462,569`) [[1]](#ref-1). The full 665,453-round corpus median is `132,092` tokens with a median `0.992` prefix hit ratio on rounds after the first [[2]](#ref-2). At `256 KiB/tok` for Qwen3-32B BF16 KV cache [[11]](#ref-11), a `58,615`-token context pins `14.31 GiB` of GPU HBM while the sandbox executes multi-second `Bash`, `exec_command`, `write_stdin`, or `webfetch` calls (`6,813` individual calls across the 200-session replay corpus: `p75 = 818 ms`, `p90 = 4,652 ms`, `p99 = 128,769 ms`) [[1]](#ref-1).

Without cross-plane coordination, every agent session wastes compute on the idle plane during both halves of every turn.

### Why `ate-egress` TCP Holding Fails Across `SuspendActor`

A natural first idea is to keep the sandbox's outbound `POST /v1/chat/completions` TCP connection open at `atenet-egress` while suspending the gVisor sandbox with `SNAPSHOT_FIDELITY_MEMORY`. Source inspection of Agent Substrate proves this approach fails structurally:

- In Agent Substrate's `cmd/ateworker-gvisor/main.go:850`, `AteWorkerService.CheckpointWorkload` calls `s.tunnel.Deactivate(ctx, attribution)` **before** taking the gVisor checkpoint (`runsc`) [[9]](#ref-9).
- Although listening sockets inside the sandbox survive memory snapshots, outbound connections traverse `atunnel` over an mTLS HTTP/1.1 or HTTP/2 `CONNECT` tunnel to `atenet-egress`. Calling `s.tunnel.Deactivate()` tears down that outbound tunnel before checkpointing completes [[9]](#ref-9).
- When `ResumeActor` restores the sandbox, any synchronous HTTP client still blocked on the pre-checkpoint socket receives a connection reset (`RemoteProtocolError`, `ReadError`, `ConnectionResetError`, or `ServerDisconnectedError`). A naive retry would re-submit the prompt to `vLLM` and pay for duplicate LLM inference.

### Working Mechanism: `xplane` Async Response Store + Deterministic `X-Agent-Call-Id` + Transparent Retry

We eliminate both TCP fragility and duplicate inference without forking agent harnesses by splitting idempotency across two small components:

1. **In-actor transport hook (`actor-shim/cpo_retry_hook.py`)**:
   - `CallIdSequence` stamps every outbound `POST /v1/chat/completions` or `/v1/responses` with a deterministic header `X-Agent-Call-Id: <session_id>:<turn_seq>:<call_seq>` alongside `X-Session-Id` and `X-Actor-Name`.
   - For Hermes Agent, `install_httpx_cpo_hook()` wraps `httpx.Client.send` and `httpx.AsyncClient.send` from `sitecustomize.py` (or uses `CPORetryTransport` / `AsyncCPORetryTransport`). For OpenCode's `:8082` loopback proxy, `aiohttp_post_with_cpo_retry()` wraps `aiohttp.ClientSession.post`.
   - On either a mid-flight tunnel disconnect (`is_suspend_disconnect_error`) or an explicit `HTTP 503` carrying `X-CPO-Suspended: true`, the hook retries the identical request body with the identical `X-Agent-Call-Id` using bounded exponential backoff (`max_retries = 8`, `initial_backoff = 50 ms`, `multiplier = 1.6`, `max_backoff = 2.0 s`, `max_total_wait = 120 s`). All non-suspend `4xx`, `500`, and plain `503` responses fail hard with zero retries [[15]](#ref-15).
2. **Shared `xplane` idempotent replay store (`xplane`, `pkg/replay/store.go`, `pkg/cpo/topo1_flow.go`)**:
   - `replay.Store` maintains a bounded (`4,096` entries, `64 MiB` cached payload cap), TTL-evicting (`10 min` after an entry settles) single-flight map keyed by `replay.ScopeKey` (session ID, atespace, `X-Agent-Call-Id`, and SHA-256 of the request body) with explicit states `pending`, `ready`, and `failed` [[8]](#ref-8).
   - On a new slow LLM request (`E[T_llm_ms] >= SuspendThresholdMs`), `CrossPlaneOrchestrator.handleSyncInfer` claims the single-flight slot via `ClaimOrWait` (`Owned = true`). `handleDirectSyncInfer` then spawns a detached goroutine (independent of the actor HTTP socket) to call upstream `vLLM`, immediately invokes `ateapi-http` `SuspendActor`, schedules `ResumeActor` (via open-loop timer or demand wake), and returns `503` with `X-CPO-Suspended: true` if the socket is still open [[8]](#ref-8).
   - When the actor wakes and retries with the same `X-Agent-Call-Id`, `ClaimOrWait` returns `Owned = false`. If the upstream call is already `ready`, `xplane` serves the cached `200 OK` body with `X-CPO-Replay-Hit: true` directly from memory. If the actor woke slightly early via prewarm (`pending`), `ClaimOrWait` blocks cleanly until `Complete` settles the entry and delivers the result immediately. On live GKE across all 3 `cross_plane_optimized` cells, every suspended LLM call recovered via replay with **zero duplicate upstream dispatch** (`replay_hits == actor_suspends`: `21/21`, `13/13`, `19/19`; `upstream_llm_calls == direct_sync_requests == vllm_ttft_samples` in every cell) [[5]](#ref-5).

![Single-Actor Mid-LLM Suspension, Replay, and Mid-Tool KV Offload Sequence](images/mid_llm_suspend_sequence.png)

---

## 3. Architecture & POC TraceLab Predictors

### Cross-Plane System Architecture

The co-located (Topology 1) POC decomposes into decoupled services deployed on GKE via `deploy/deploy.sh`, paired with Part 1 symmetric frontends (`adk-web`, `kagent`, or `librechat`) and **Prometheus + Grafana** for unified telemetry [[17]](#ref-17) [[20]](#ref-20):

![Cross-Plane Always-On Agent Architecture](images/architecture_overview.png)

#### Reusable Stack vs. New Components

Replacing our earlier custom UI/gateway with Part 1 (`demos/always-on-sandboxed-agent/`: symmetric frontends + headless `session-router`) plus Prometheus/Grafana cut UI and session-routing glue by **91.7%** (`8,304 -> 691` LoC in `session-router/server.py`, `~700` LoC). The architecture pairs off-the-shelf building blocks with one new reusable orchestrator (`xplane`) and two thin co-located topology adapters/shims (Part 1 `../always-on-sandboxed-agent/session-router/` and `actor-shim/cpo_retry_hook.py`), folding the POC-only TraceLab latency predictor (`router-plugin/`) into `llm-d-router`'s hook model rather than adding a standalone architecture tier:

| Component | Status | Role | Why Built or Reused |
| :--- | :--- | :--- | :--- |
| **Symmetric Part 1 Frontends (`adk-web`, `kagent`, `librechat`)** | Existing (Off-the-Shelf, Part 1) | Pluggable UIs (**Google ADK Web**, **kagent**, or **LibreChat (MIT)** + MongoDB via `../../shared/frontends/librechat/base.yaml` and `../always-on-sandboxed-agent/frontends/`) wired to `../always-on-sandboxed-agent/deploy/session-router.yaml` (`X-Session-Id`) [[16]](#ref-16). | Eliminates custom HTML/JS/CSS frontend and chat-transcript DB; cuts UI/gateway glue by `91.7%` (`8,304 -> 691` LoC). |
| **Agent Substrate** | Existing (Off-the-Shelf) | `ate-api-server`, `atenet-router`, `atenet-egress`, and gVisor `SNAPSHOT_FIDELITY_MEMORY` `SuspendActor` / `ResumeActor` (`0 vCPU / 0 GiB`) [[9]](#ref-9). | Upstream sandbox checkpoint/restore and SPIFFE mTLS networking plane. |
| **Agent Harness (Hermes Agent / OpenCode)** | Existing (Off-the-Shelf) | Runs unmodified Hermes Agent and OpenCode inside each `2 vCPU / 4 GiB` gVisor sandbox in the co-located Topology 1 architecture [[20]](#ref-20). | Zero harness fork required; standard OpenAI chat clients work unchanged. |
| **`llm-d-router` + `vLLM`** (with POC-only TraceLab predictor plugin in `router-plugin/`) | Existing (Off-the-Shelf) + POC Predictor | EPP `SessionControlAPI` (`/v1alpha/sessions/{id}/{archive,prefetch}`), `vLLM` `OffloadingConnector` for GPU HBM <-> Host-DRAM KV tiering [[13]](#ref-13), and the **POC-experiment-only** TraceLab predictor (`router-plugin/`, run standalone as `router-predictor-proxy`) emitting `llm-d-router`-shaped `PreRequest` (`E[T_llm]`) and `ResponseComplete` (`E[T_tool]`) latency hints [[14]](#ref-14). | Upstream inference serving and tiered KV cache offload/prefetch. The TraceLab predictor is scoped strictly to this POC experiment; a production-grade online/ML predictor is follow-up work. |
| **Prometheus & Grafana** | Existing (Off-the-Shelf) | Scrapes `/metrics` from `vLLM`, `llm-d` EPP, Agent Substrate, and `xplane` into `deploy/observability/grafana-cross-plane-dashboard.json` [[16]](#ref-16). | Replaces bespoke JavaScript dashboard charts with standard observability. |
| **`xplane` (Phase 2 Topology 1)** | **New (Reusable)** | Single-container Topology 1 orchestrator (`commit b476628`): bounded `X-Agent-Call-Id` replay store (`pkg/replay/store.go`), detached upstream LLM calls (`pkg/cpo/topo1_flow.go`), direct `ateapi-grpc` suspend/resume with split circuit breakers, streaming SSE Frame-1 wake, `--unconditional-suspend`, and optional `session-control` KV offload/prefetch [[8]](#ref-8). | Core reusable cross-plane orchestrator coordinating idle windows directly in front of `agent-substrate-epp` with zero sidecars and zero duplicate upstream dispatch. |
| **Session Router** (`../always-on-sandboxed-agent/session-router/`) | **Part 1 Adapter (Reused)** | Headless OpenAI-compatible router (`GET /v1/models`, `POST /v1/chat/completions`, `X-Session-Id` -> `agent-<sha256[:32]>` mapping, `CONTROLLER=substrate` or `CONTROLLER=ax` with `AX_GATEWAY_NAME=cpo-egress`, SPIFFE mTLS, SSE tool-progress Markdown deltas, and `IdleSuspender`) [[16]](#ref-16). | Thin headless adapter in Part 1 bridging frontends to Agent Substrate / AX actors without owning a UI or chat DB. |
| **Retry Hook** (`actor-shim/cpo_retry_hook.py`) | **New (Topology Adapter / Shim)** | In-actor `httpx`/`aiohttp` transport shim resolving actor identity from `ACTOR_NAME`/`HOSTNAME`/`socket.gethostname()`, stamping deterministic `X-Agent-Call-Id`, and retrying mid-LLM `tunnel.Deactivate()` TCP drops or `503 X-CPO-Suspended: true` [[15]](#ref-15). | Prevents unmodified synchronous harnesses (including AX gVisor pods without `HOSTNAME` env vars) from crashing or duplicating LLM inference across mid-LLM `SuspendActor`. |

### POC-Only Causal 50/50 Holdout Predictor Design

> [!NOTE]
> **POC Experiment Scope**: The TraceLab lookup predictor in `router-plugin/` and `bench/run_tracelab_ablation.py` is **for this POC experiment only**. It validates the cross-plane control-loop contracts (`PreRequest` / `ResponseComplete` advisory headers) on real traces without requiring online model training. Replacing it with a production-grade online/ML latency predictor (incorporating command prefixes, per-session EWMA features, and live queue depth) is tracked as follow-up work in Section 6.

To guarantee zero data leakage in our offline ablation, `bench/run_tracelab_ablation.py` implements `CausalTraceLabPredictor` using a deterministic, target-blind 50/50 session-level split of TraceLab `v0.0.2` (`replay_sessions.jsonl`):

- **Split provenance**: Sessions are partitioned by provider (`claude`: 132, `codex`: 68), sorted lexicographically by deterministic SHA-256-derived `session_id`, and assigned alternatingly (`even -> train`, `odd -> test`). This produces **100 train sessions** (`2,750` rounds, `3,544` tool calls) and **100 held-out test sessions** (`2,330` rounds, `2,139` tool-bearing rounds, `3,269` tool calls; `66` Claude, `34` Codex) with **`train_test_overlap_count = 0`** [[3]](#ref-3) [[6]](#ref-6).
- **Causal Plane A LLM predictor (`PreRequest`)**: Never accesses the current round's `output_tokens`. Instead, it computes deterministic prefill/TTFT from prompt token counts and looks up decode duration in a 4D empirical bucket table `(provider, input_bucket, append_bucket, prev_output_ewma_bucket)` where `prev_output_ewma` is the session's causal EWMA of prior rounds' output tokens (`alpha = 0.5`, initialized to `-1` on round 0). Sparse buckets (`count < 5`) back off hierarchically (`4d -> 3d -> 2d -> 1d -> global`). Across the `2,330` test rounds, `2,282` (`97.9%`) hit `4d`, `43` (`1.8%`) hit `3d`, and `5` (`0.2%`) hit `2d` (`0` `1d` or global fallbacks) [[4]](#ref-4) [[6]](#ref-6).
- **Causal Plane B Tool predictor (`ResponseComplete`)**: Uses only the tool names emitted in the completed LLM response, looking up each tool's training `p75` wall latency and taking the parallel max across calls in the round. Using `p75` rather than `p50` intentionally captures heavy-tailed shell and network tools (`bash`, `write_stdin`, `webfetch`, `websearch`) while leaving fast filesystem tools (`read`, `edit`, `taskupdate`) resident in HBM [[6]](#ref-6).
- **Runtime Go POC proxy (`router-plugin/predictor.go`)**: The standalone Go `router-predictor-proxy` used in the live GKE benchmark implements a 3D bucket table `(input_bucket, append_bucket, est_output_bucket)` fed from request `max_output_tokens`/`max_tokens` (or `DefaultEstOutputTokens = 256`) plus a learned multi-tool concurrency factor (`defaultMultiToolFactor = 1.14`, refit to the training median multi-tool span ratio) [[14]](#ref-14).

### Holdout Predictor Accuracy (`bench/results/predictor_accuracy.json`)

Source keys: `holdout_evaluation.llm_predictor.*` and `holdout_evaluation.tool_predictor.*` [[4]](#ref-4).

**Regression Error on Held-Out Test Set**:

| Predictor & Estimator | Evaluated N | MAE (ms) | Median AE (ms) | P90 AE (ms) | RMSE (ms) | Bias (ms) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| Causal LLM (`conditional_mean_4d`, used for suspend/prewarm) | 2,330 rounds | 11,884.48 | 7,025.45 | 23,333.03 | 23,926.74 | +1,247.89 |
| Causal LLM (`p50` estimator) | 2,330 rounds | 9,283.07 | 3,160.00 | 16,604.00 | 24,522.28 | -5,487.66 |
| Tool Wait (`per_tool_p75_parallel_max`, used for KV offload) | 2,139 tool rounds | 6,297.94 | 566.00 | 4,984.00 | 29,552.18 | -3,636.56 |
| Tool Wait (`p50` estimator) | 2,139 tool rounds | 5,641.72 | 82.00 | 5,013.80 | 28,951.13 | -5,280.57 |

**Binary Decision Classification on Held-Out Test Set**:

| Decision Task | Threshold (ms) | TP | FP | TN | FN | Precision | Recall | F1 | Accuracy | Wall-Time Weighted Recall |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Plane A Suspend (LLM) | **500** (default) | 2,233 | 97 | 0 | 0 | 0.9584 | 1.0000 | **0.9787** | 0.9584 | **1.0000** |
| Plane A Suspend (LLM) | 1,000 | 2,142 | 188 | 0 | 0 | 0.9193 | 1.0000 | 0.9580 | 0.9193 | 1.0000 |
| Plane A Suspend (LLM) | 1,500 | 2,042 | 288 | 0 | 0 | 0.8764 | 1.0000 | 0.9341 | 0.8764 | 1.0000 |
| Plane A Suspend (LLM) | 2,500 | 1,865 | 446 | 14 | 5 | 0.8070 | 0.9973 | 0.8921 | 0.8064 | 0.9991 |
| Plane A Suspend (LLM) | 5,000 | 1,285 | 776 | 205 | 64 | 0.6235 | 0.9526 | 0.7537 | 0.6395 | 0.9634 |
| Plane B KV Offload (Tool) | **500** | 614 | 897 | 583 | 45 | 0.4064 | 0.9317 | **0.5659** | 0.5596 | **0.9580** |
| Plane B KV Offload (Tool) | 1,000 | 362 | 575 | 987 | 215 | 0.3863 | 0.6274 | 0.4782 | 0.6307 | 0.8209 |
| Plane B KV Offload (Tool) | **1,500** (default) | 341 | 564 | 1,097 | 137 | 0.3768 | 0.7134 | **0.4931** | 0.6723 | **0.7999** |
| Plane B KV Offload (Tool) | 3,000 | 88 | 44 | 1,759 | 248 | 0.6667 | 0.2619 | 0.3761 | 0.8635 | 0.1695 |
| Plane B KV Offload (Tool) | 5,000 | 80 | 51 | 1,822 | 186 | 0.6107 | 0.3008 | 0.4030 | 0.8892 | 0.1706 |

**Key predictor insight**: Point regression MAE is high (`11.9 s` LLM, `6.3 s` Tool) because coding-agent outputs and shell runs are heavy-tailed (`RMSE = 23.9 s` and `29.6 s`). However, **threshold classification is far more accurate than point prediction**: at `500 ms`, Plane A reaches `F1 = 0.9787` (`100%` wall-time recall) because `95.8%` of LLM rounds exceed `500 ms`; at `1500 ms`, Plane B reaches `0.7999` wall-time-weighted recall (rising to `0.9580` at `500 ms`), capturing most idle HBM seconds even when fast `bash` calls cause false positives (`Precision = 0.3768`).

---

## 4. Live GKE Phase 2 Fixed-Capacity Benchmark & Verification

### Live Cluster Testbed & Methodology (`bench/results/live_gke_capacity_results.json`)

Every turn in our primary benchmark runs live on GKE cluster `gke-reference-cluster` (`europe-west4-a`) in namespace and atespace `xplane-bench` with **zero mocks, zero stubs, zero `ateapi-http-bridge` sidecar, and zero `router-predictor-proxy`** [[5]](#ref-5) [[7]](#ref-7):

```text
bench-driver -> atenet-router (SPIFFE mTLS)
             -> ateworker-gvisor actor on fixed 4-slot xplane-bench-pool
             -> single-container xplane (:8085 data / :9090 admin; ateapi-grpc, frame1, unconditional-suspend, split breakers)
             -> upstream agent-substrate-epp (llm-d-agent-substrate:80)
             -> upstream 2x gpu-vllm-decode (4x NVIDIA H100 80GB HBM3, 2x TP=2, Qwen/Qwen3-32B, vLLM v0.34.0 OffloadingConnector)
```

- **Fixed actor pool (`xplane-bench-pool`)**: `2` worker replicas, each capped at `4 vCPU` and `8,448 MiB` RAM. Each `xplane-bench-actor` requests `2,000 mCPU` and `4 GiB` RAM (`4,294,967,296` bytes), creating a hard physical ceiling of **`4` simultaneous `RUNNING` actors** (`fixed_max_simultaneous_running_actors = 4`) [[5]](#ref-5).
- **Live vLLM serving backend (`llm-d-agent-substrate/gpu-vllm-decode`)**: `2` replicas (`10.76.7.8`, `10.76.7.7`), `4x NVIDIA H100 80GB HBM3` (`2x TP=2` on `a3-highgpu-4g`), `docker.io/vllm/vllm-openai:v0.34.0`, `Qwen/Qwen3-32B` (64k YaRN context with the `rope_parameters` `rope_theta: 1000000.0` fix for `v0.34.0`/`transformers` v5), `OffloadingConnector` with `300 GiB` (`322,122,547,200` bytes) Host-DRAM offload per pod [[5]](#ref-5).
- **Sweep parameters**: `concurrencies = [4, 8, 12]` (`1x`, `2x`, and `3x` pool capacity) across `2` arms toggled live via `POST /v1alpha/config` on `xplane`: `baseline` (cross-plane suspend OFF) and `cross_plane_optimized` (Phase 2 `ateapi-grpc` + `frame1` + `unconditional-suspend` + `in_actor_replay` ON). Each session runs `turns_per_session = 3` multi-turn coding/tool-use rounds carrying `135` context modules (~10k-token unique session context) with real in-sandbox `Bash` execution (`tool_sleep_s = 3.0`, `launch_stagger_s = 0.4`, `admission_timeout_s = 22.0`, `turn_timeout_s = 120.0`). Every cell cleans up all benchmark actors before starting the next cell (`cleanup_errors = []` in all 6 cells) [[5]](#ref-5).

![Live GKE Fixed-Capacity Benchmark: Concurrent Sessions Served and Sustained User Throughput](images/live_gke_capacity_sweep.png)

![Live GKE Latency, vLLM TTFT, and Sandbox Occupancy](images/live_gke_latency_and_resources.png)

### Complete Control-Plane, `vLLM`, and Circuit-Breaker Telemetry (6 Live GKE Phase 2 Cells)

Source: `bench/results/live_gke_capacity_results.json` (`cells[*].{mean_running_actors,xplane_deltas,vllm_deltas}`) [[5]](#ref-5).

| Concurrency | Arm | Mean Run | Actor Susp / Replay | Direct Sync == vLLM TTFT n | vLLM Prefix Hit | Peak KV% | GPU->CPU (GB) | SB / RB Breaker Open | Fail-Open Err |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | `baseline` | 3.38 | 0 / 0 | 22 == 22 | 81.25% | 20.35% | 18.32 | 0 / 0 | 0 |
| 4 | `cross_plane_optimized` | **1.31** | 21 / 21 | 21 == 21 | 80.37% | 20.19% | 18.37 | 0 / 0 | 0 |
| 8 | `baseline` | 3.25 | 0 / 0 | 37 == 37 | 77.78% | 20.02% | 35.80 | 0 / 0 | 0 |
| 8 | `cross_plane_optimized` | **2.65** | 13 / 13 | 38 == 38 | 78.37% | 20.38% | 36.57 | 0 / 0 | 0 |
| 12 | `baseline` | 3.53 | 0 / 0 | 37 == 37 | 77.80% | 10.37% | 36.27 | 0 / 0 | 0 |
| 12 | `cross_plane_optimized` | **2.65** | 19 / 19 | 57 == 57 | 78.44% | 35.44% | 55.67 | 0 / 0 | 0 |

### Key Verified Findings & Phase 2 Production Improvements

1. **Breaks the 4-slot hard cap at 3x oversubscription with zero duplicate LLM calls**:
   - At `Concurrency = 12` (3x pool capacity), `baseline` rejects `4/12` sessions with live Agent Substrate `HTTP 503` (`turn_1:no_worker_room_503`), completing `8/12` (`66.7%`) sessions and `24/36` turns. `cross_plane_optimized` completes **12/12 (`100.0%`)** sessions and **36/36** turns (`+50.0%` completed turns, `0` errors) while keeping `peak_running_actors <= 4`. Every suspended LLM call replays cleanly (`21/21`, `13/13`, `19/19`) with exact 1:1 upstream dispatch (`vllm_ttft_samples == direct_sync_requests == upstream_llm_calls` in all 6 cells, zero synthetic prewarm inflation) [[5]](#ref-5).
2. **2x oversubscription (`Concurrency = 8`) delivers lower tail latency and higher throughput**:
   - `cross_plane_optimized` cuts wall time by **`-13.8%`** (`41.16 s -> 35.48 s`), cuts p90 turn latency by **`-36.7%`** (`26,323.55 ms -> 16,667.11 ms`), raises output throughput by **`+21.2%`** (`95.60 -> 115.87 tok/s`) and turns/min by **`+16.0%`** (`34.99 -> 40.59`), and lowers vLLM TTFT p50 from `87.14 ms` to `72.00 ms` [[5]](#ref-5).
3. **At-capacity (`Concurrency = 4`) cuts active sandbox occupancy by `-61.2%`**:
   - Mean active running actors drop from `3.38` to `1.31` (`-61.2%`) with `+40.25 ms` (`+0.58%`) p50 turn latency delta (`6,920.14 -> 6,960.39 ms`, within run-to-run variance) and `21/21` replay hits [[5]](#ref-5).
4. **Split suspend/resume circuit breakers resolve the earlier `tool_breaker` bottleneck**:
   - Splitting `SuspendActor` and `ResumeActor` onto independent circuit breakers and exempting transient `ResourceExhausted` capacity responses on `ResumeActor` eliminated breaker trips under live oversubscription: across `Concurrency = 8` (`8` transient `ResourceExhausted` retries) and `Concurrency = 12` (`12` retries), `suspend_breaker_open_transitions = 0`, `resume_breaker_open_transitions = 0`, and `control_errors_fail_open = 0` in all 6 cells [[5]](#ref-5) [[8]](#ref-8).
5. **Live AX `hermes-ax-cpo` + `cpo_retry_hook.py` validation**:
   - Validated end-to-end on live GKE AX (`CONTROLLER=ax`, `cpo-egress` Gateway, `hermes-ax` template, `cpo_retry_hook.py` with `socket.gethostname()` fallback for AX gVisor pods lacking `ACTOR_NAME`/`HOSTNAME` env vars): `27/27` streamed SSE requests, `10` mid-LLM suspends, `9/9` replay hits, and `0` errors.
6. **H100 HBM headroom & `OffloadingConnector` telemetry**:
   - Peak HBM KV cache utilization reached `35.44%` at `Concurrency = 12` `cross_plane_optimized` (`78.44%` prefix-cache hit rate; `55.67 GB` asynchronously mirrored GPU->CPU into the `300 GiB` DRAM tier; `0` CPU->GPU reloads needed because HBM stayed well below eviction). This directly motivates Section 5's offline trace-driven replay under HBM-constrained (`80 GiB/replica`) budgets [[5]](#ref-5).

**Reproducing live charts and offline analysis**:
```bash
cd demos/cross-plane-always-on-agent
# Regenerate live GKE benchmark charts from committed raw JSON
~/.local/bin/uv run --with matplotlib --with numpy python3 bench/generate_live_gke_charts.py

# Re-run unit tests and complementary offline TraceLab ablation + charts
~/.local/bin/uv run --with pytest pytest bench/test_ablation.py -v
~/.local/bin/uv run python3 bench/run_tracelab_ablation.py
~/.local/bin/uv run --with matplotlib --with numpy python3 bench/generate_charts.py
```

---

## 5. Complementary Offline Analysis: 5-Arm TraceLab `v0.0.2` Oracle-Ceiling & Sensitivity Sweeps

Because the live `4x H100` (`320 GiB` HBM) GKE pool stays below HBM eviction pressure (`10.37%-35.44%` peak KV usage) at `Concurrency <= 12`, we use a deterministic trace-driven replay (`bench/run_tracelab_ablation.py`) over the 100 held-out TraceLab `v0.0.2` sessions (`dataset_sha256: 47c35596add1b26f1b0fc500f77ac0ee4857e9382d9c7e91130f56d9d7432564`) to quantify **HBM-constrained concurrency ceilings**, **oracle upper bounds**, **Plane A prewarm strategies**, **Plane B offload thresholds**, **Claude vs. Codex splits**, and **gRPC vs. CLI lifecycle profiles** [[3]](#ref-3) [[6]](#ref-6).

### Modeled Physics & Parameter Provenance

Each replay parameter is labeled as a reported GKE measurement, a model-config constant, or a modeling assumption:

| Parameter | Value | Formula / Provenance |
| :--- | :--- | :--- |
| LLM Timing Model | `120 ms` TTFT, `12k tok/s` prefill, `0.002 ms/tok` prefix, `50 tok/s` decode | `T_llm_ms = 120 + (newly_append / 12000)*1000 + prefix*0.002 + (output / 50)*1000` (modeling assumption; no raw H200 calibration artifact located) [[12]](#ref-12) |
| Active Actor Footprint | `2.0 vCPU`, `4.0 GiB RAM` (`0 / 0` suspended) | Modeling assumption matching Agent Substrate gVisor sandbox sizing [[3]](#ref-3) |
| Actor Lifecycle: `grpc_control_plane` | `64 ms` suspend, `93 ms` resume + `200 ms` modeled HTTP readiness/replay margin = `293 ms` wake | Reported as measured live on GKE `gke-reference-cluster` (Agent Substrate commit `b34fbee7`); raw log not located in this workspace [[10]](#ref-10) |
| Actor Lifecycle: `cli_http_wake` | `182 ms` suspend, `803 ms` full HTTP wake | Reported as measured live on GKE `always-on-agents` (`llm-d-router` worktree `poc-ab-51ea`); raw log not located in this workspace [[10]](#ref-10) |
| KV Footprint (`Qwen3-32B` BF16 GQA) | `262,144 B/tok` (`256 KiB/tok`, `0.000244140625 GiB/tok`) | `2 (K,V) * 64 layers * 8 kv_heads * 128 head_dim * 2 B` (model-config constant) [[11]](#ref-11) |
| PCIe Gen5 HBM <-> Host-DRAM | `32.0 GB/s` nominal, **`24.0 GB/s` sustained** | Modeling assumption for `vLLM OffloadingConnector` `TieringOffloadingSpec` (`t_xfer_ms = kv_bytes / 2.4e7`) [[12]](#ref-12) |
| Replica HBM KV Capacity | `80.0 GiB` | Modeling assumption: single-replica KV cache budget for concurrency calculation |
| Speculative KV Clean-Evict Hold | `1,000.0 ms` | Host-DRAM retains an immutable copy; if a heavy-tail tool outlives `t_kv_ready + 1000 ms`, HBM drops cleanly (`0 ms` write-back) and demand-reloads at `T_tool` (modeling assumption) [[6]](#ref-6) |

### 5-Arm Attribution & Oracle Ceiling (100 Held-Out TraceLab Sessions, gRPC `64 ms / 293 ms`)

| Arm | Actor vCPU-s | Actor vCPU Saved | Total HBM GiB-s | Total HBM Saved | Tool-Idle HBM Freed | Eff. KV Concurrency | Mean Turn (ms) | Net Turn OH |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `baseline` (Always-On) | 85,325.73 | 0.00% | 862,102.38 | 0.00% | 0.00% | 1.000x (3.96 sess) | 18,310.24 | +0.000% |
| `plane_a_actor_only` | 52,223.40 | **38.80%** | 862,102.38 | 0.00% | 0.00% | 1.000x (3.96 sess) | 18,526.30 | +1.180% |
| `plane_b_kv_only` | 85,325.73 | 0.00% | 735,327.04 | **14.71%** | **59.95%** | **1.172x** (4.64 sess) | 18,404.68 | +0.516% |
| `combined_cross_plane` | 52,223.40 | **38.80%** | 735,327.04 | **14.71%** | **59.95%** | **1.172x** (4.64 sess) | 18,620.74 | **+1.696%** |
| `oracle_upper_bound` | 27,434.98 | 67.85% | 677,724.85 | 21.39% | 87.18% | 1.272x (5.04 sess) | 18,310.24 | +0.000% |

*Source: `bench/results/ablation_results.json` keys `profiles.grpc_control_plane.arms.*` [[3]](#ref-3). Default thresholds: `suspend_threshold_ms = 500`, `kv_offload_threshold_ms = 1500`. Concurrent session counts assume an `80 GiB` HBM KV budget per replica (`Qwen3-32B` BF16 `256 KiB/tok`) [[11]](#ref-11).*

![TraceLab v0.0.2 5-Arm Cross-Plane Ablation and Plane A Prewarm Strategy Trade-off](images/ablation_savings.png)

### Exact Additive Attribution & Secondary Cross-Plane Coupling

Because Plane A acts exclusively during LLM generation (`T_llm`) and Plane B acts exclusively during tool execution (`T_tool`), their primary resource savings add exactly in the replay. This holds by construction: the simulator evaluates the two planes independently per round and reports second-order coupling separately below [[3]](#ref-3) [[6]](#ref-6):

- **Plane A (`plane_a_actor_only`)** suspends all `2,330` rounds (`500 ms` threshold), freeing `33,102.33 vCPU-s` (`38.80%`) and `66,204.66 GiB-s` of actor RAM (`17,054.58 s` suspended out of `42,662.86 s` baseline wall time), with `0.00%` KV change and `+1.180%` turn overhead (`216.06 ms` mean wake stall, `25.54%` prewarm hit rate).
- **Plane B (`plane_b_kv_only`)** triggers `905` KV offloads across `2,139` tool rounds (`1500 ms` threshold), freeing `126,775.34 GiB-s` of HBM (`14.71%` of total HBM, **`59.95%`** of the `211,485.53 GiB-s` tool-idle HBM pool), lifting effective single-replica HBM concurrency from `3.96` to `4.64` sessions (`1.1724x`) at `+0.516%` turn overhead (`102.87 ms` mean reload stall, `330.52 ms` p90 reload stall), with `0.00%` actor change.
- **Combined (`combined_cross_plane`)** achieves the exact sum of both planes (**`38.80%` Actor vCPU + `14.71%` Total HBM / `59.95%` Tool-Idle HBM**) at **`+1.696%`** net turn overhead (`1.180% + 0.516%`), capturing `57.18%` of Oracle Actor vCPU savings and `68.76%` of Oracle HBM savings at default open-loop timer settings [[3]](#ref-3).

**Secondary cross-plane coupling (transparent accounting)**: `run_tracelab_ablation.py` separately measures two second-order stall interactions:
1. **KV reload stall held by active actor**: `440.07 vCPU-s` (`0.52%` of baseline `85,325.73 vCPU-s`). Even if deducted from Plane A, net Actor vCPU savings remain `38.28%`.
2. **Wake stall held in HBM before tool execution**: `8,700.05 GiB-s` (`1.01%` of baseline `862,102.38 GiB-s`) under `predictor_mean`, falling to **`1,781.12 GiB-s` (`0.21%`)** under `sse_frame1_streaming`. Even if deducted from Plane B, net total HBM savings remain `13.70%` (`14.50%` under `sse_frame1_streaming`) [[3]](#ref-3).

### Plane A Prewarm Strategy Trade-Off (gRPC Combined Arm)

Open-loop timer prewarming (`predictor_mean`) leaves `29.05` percentage points of Actor vCPU savings on the table compared to Oracle (`38.80%` vs. `67.85%`) because high LLM decode variance causes early timers to wake actors prematurely (actors stay active for `44.41%` of baseline LLM wall time, including suspend and wake transitions) while late timers miss prewarm (`25.54%` hit rate). Comparing four prewarm policies exposes a crisp Pareto frontier (`sensitivity.prewarm_strategy_comparison.grpc_control_plane`) [[3]](#ref-3):

| Plane A Prewarm Strategy (gRPC Combined) | Actor vCPU Saved | % of Oracle | Prewarm Hit Rate | Added Wake Stall Mean / p50 / p90 (ms) | Wake Stall HBM Coupling (GiB-s) | Combined Net Turn OH |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `predictor_p50` (early timer) | 27.51% | 40.54% | 50.21% | 141.37 / 0.0 / 293.0 | 5,464.30 | +1.288% |
| `predictor_mean` (default timer) | 38.80% | 57.18% | 25.54% | 216.06 / 293.0 / 293.0 | 8,700.05 | +1.696% |
| **`sse_frame1_streaming`** (first tool-call token) | **40.33%** | **59.44%** | **83.65%** | **44.93 / 0.0 / 282.4** | **1,781.12** | **+0.761%** |
| **`demand_wake_on_complete`** (wake on finish) | **67.84%** | **99.99%** | 0.00% | 293.00 / 293.0 / 293.0 | 11,755.87 | **+2.116%** |
| `oracle_upper_bound` | 67.85% | 100.00% | 100.00% | 0.00 / 0.0 / 0.0 | 0.00 | +0.000% |

**Design recommendation**:
- For **latency-sensitive interactive sessions**, use **`sse_frame1_streaming`** (triggering `ResumeActor` on the first tool-call SSE token, matching the co-design doc's `/v1/callbacks/frame1` contract): it slashes wake stall by `4.8x` (`216.06 ms -> 44.93 ms`), raises prewarm hits to `83.65%`, and cuts combined turn overhead to **`+0.761%`** while improving Actor vCPU savings to `40.33%`. This strategy is simulated only: at commit `5be62400` the Topology 1 detach path forces non-streaming upstream calls and wires only `open-loop-timer` and `demand-wake`, so Frame-1 wake needs follow-up work in `xplane` [[8]](#ref-8).
- For **cost-optimized background or batch agents**, use **`demand_wake_on_complete`**: when gRPC wake is `293 ms` against an `18.3 s` mean turn, waking strictly on LLM completion captures **`99.99%` of Oracle Actor vCPU savings (`67.84%`)** for only `+2.116%` total turn overhead (including Plane B).

![Cross-Plane Sensitivity Analysis: Lifecycle Profiles, Threshold Sweeps & Provider Attribution](images/latency_overhead_and_sensitivity.png)

### Plane B KV Offload Threshold Sensitivity

Source: `sensitivity.plane_b_kv_offload_threshold_sweep` and `profiles.grpc_control_plane.arms.oracle_upper_bound` [[3]](#ref-3). `% of Oracle HBM` is saved GiB-s divided by Oracle saved GiB-s.

| `kv_offload_threshold_ms` | Offloads (/2,139) | Total HBM Saved | Tool-Idle HBM Freed | % of Oracle HBM | KV Prewarm Hit Rate | Mean / p90 Reload Stall (ms) | Eff. KV Concurrency | Plane B Turn OH |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **500 ms** | **1,510** | **19.32%** | **78.77%** | **90.35%** | 7.88% | 158.36 / 581.77 | **1.240x** (4.91 sess) | **+0.794%** |
| 1,000 ms | 937 | 15.48% | 63.12% | 72.40% | 7.47% | 104.20 / 336.41 | 1.183x (4.68 sess) | +0.522% |
| **1,500 ms** (default) | 905 | 14.71% | 59.95% | 68.76% | 7.40% | 102.87 / 330.52 | 1.172x (4.64 sess) | +0.516% |
| 3,000 ms | 132 | 3.99% | 16.28% | 18.68% | 12.88% | 25.19 / 0.00 | 1.042x (4.12 sess) | +0.126% |
| 5,000 ms | 131 | 3.99% | 16.28% | 18.68% | 12.98% | 25.12 / 0.00 | 1.042x (4.12 sess) | +0.126% |
| `oracle_upper_bound` | 524 | 21.39% | 87.18% | 100.00% | 100.00% | 0.00 / 0.00 | 1.272x (5.04 sess) | +0.000% |

**Why `500 ms` outperforms `1500 ms` by +18.8 points on tool-idle HBM**: In TraceLab `v0.0.2`, Codex's dominant tool `exec_command` (`1,185` train calls, `1,090` test calls) has `train_p75 = 608.0 ms` (`test_p75 = 1,100.5 ms`, `test_p90 = 2,328.6 ms`) [[4]](#ref-4). At the `1500 ms` default, `exec_command` never triggers offload, leaving `83.89%` of Codex tool-idle HBM untouched. Lowering the threshold to `500 ms` captures `exec_command` without offloading fast `read` (`train_p75 = 74.5 ms`) or `edit` (`train_p75 = 125.0 ms`) calls, reaching **`90.35%` of the Oracle HBM ceiling** (`19.32%` total / `78.77%` tool-idle) for only `+0.278` percentage points of additional turn overhead (`+0.516% -> +0.794%`). Raising the threshold to `3000 ms` drops `bash` (`train_p75 = 2,004.0 ms`), collapsing HBM savings to `3.99%`.

### Provider Breakdown (Claude vs. Codex) & Actor Lifecycle Profile Sensitivity

**Provider Split (gRPC Profile, Default `500 ms / 1500 ms` Thresholds; `provider_breakdown_grpc`)** [[3]](#ref-3):

| Provider (Test Split) | Combined Actor vCPU Saved | Oracle Actor vCPU Saved | Combined Total HBM Saved | Combined Tool-Idle HBM Freed | Oracle Tool-Idle HBM Freed | Combined Turn OH |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Claude** (66 sess, 1,470 rnds) | 35.13% | 65.08% | **19.14%** | **79.33%** | 89.87% | +1.747% |
| **Codex** (34 sess, 860 rnds) | **47.52%** | 74.44% | 4.11% | 16.11% | 81.11% | +1.574% |

Claude sessions rely heavily on `bash` (`train_p75 = 2,004.0 ms`), so the `1500 ms` threshold already captures `79.33%` of Claude's tool-idle HBM (`88.28%` of Oracle). Codex spends a larger share of wall time in LLM decode (`74.44%` Oracle Actor vCPU vs. `65.08%` for Claude) and runs `exec_command` for tools, which directly explains why Codex benefits most from lowering the Plane B threshold to `500 ms`.

**Actor Lifecycle Profile Comparison (`grpc_control_plane` vs. `cli_http_wake`)** [[3]](#ref-3) [[10]](#ref-10):

| Profile (Combined Arm, `500 / 1500 ms`) | Suspend / Wake (ms) | `predictor_mean` vCPU Saved (OH) | `sse_frame1` vCPU Saved (OH) | `demand_wake` vCPU Saved (OH) | Oracle vCPU Saved |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `grpc_control_plane` (direct gRPC) | 64 / 293 | **38.80%** (+1.696%) | **40.33%** (+0.761%) | **67.84%** (+2.116%) | 67.85% |
| `cli_http_wake` (`kubectl ate` + HTTP) | 182 / 803 | 35.37% (+3.691%) | 39.14% (+1.304%) | 64.41% (+4.901%) | 64.61% |

Even under the slower `cli_http_wake` path (`803 ms` wake), `sse_frame1_streaming` keeps combined turn latency overhead at **`+1.304%`** (`77.17%` prewarm hit rate, `144.24 ms` mean wake stall) while saving `39.14%` Actor vCPU and `14.71%` total HBM. Moving `xplane`'s `ActorPlane` backend from `kubectl ate` subprocess calls (`--actor-backend=kubectl-ate`) to direct gRPC cuts **combined turn overhead** (including Plane B's `+0.516%`) by `2.18x` for timer prewarm (`+3.691% -> +1.696%`) and `2.32x` for demand wake (`+4.901% -> +2.116%`). Pure Plane A wake overhead drops `2.69x` for timer prewarm (`+3.176% -> +1.180%`, `581.48 -> 216.06 ms`) and `2.74x` for demand wake (`803 -> 293 ms`).

---

## 6. Limitations, Failure Modes, & Follow-Ups

### Completed Phase 2 Upgrades

The four primary engineering gaps identified in the initial POC are now implemented and verified live on GKE:

- **Direct gRPC `ActorPlane` (`--actor-backend=ateapi-grpc`)**: Eliminated the `ateapi-http-bridge` sidecar in `deploy/02-cpo.yaml`, calling Agent Substrate directly over TLS/mTLS gRPC [[8]](#ref-8).
- **Streaming SSE Frame-1 wake (`--prewarm-mode=frame1`) & unconditional suspend (`--unconditional-suspend`)**: Wired streaming Frame-1 tool-call detection into `xplane`'s Topology 1 detach path (with automatic demand-wake fallback for `stream: false`) and removed `router-predictor-proxy` from the default deploy path [[8]](#ref-8).
- **Split suspend/resume circuit breakers with `ResourceExhausted` exemption**: Isolated `SuspendActor` and `ResumeActor` breakers so transient pool-full responses never disable slot reclamation (`0` breaker opens across all 6 live H100 cells) [[5]](#ref-5) [[8]](#ref-8).
- **Live AX Hermes validation + `socket.gethostname()` fallback**: Validated `cpo_retry_hook.py` end-to-end inside live AX `hermes-ax-cpo` pods (`27/27` streamed requests, `10` suspends, `9/9` replays, `0` errors) and added `socket.gethostname()` fallback when `ACTOR_NAME`/`HOSTNAME` env vars are unset [[15]](#ref-15).

### Remaining Limitations & Follow-Ups

1. **AX `session-router` turn-handle polling & dual-controller alignment**:
   - In `CONTROLLER=ax` mode, `session-router` creates AX `Task`/`Gateway` resources while `xplane` invokes Agent Substrate `SuspendActor`/`ResumeActor` directly underneath AX on the mid-LLM hot path. Long-running multi-tool turns can also outlive a single synchronous HTTP proxy hop if `session-router` does not poll AX turn handles.
   - **Follow-up**: Add asynchronous turn-handle polling in `session-router` and align mid-LLM suspend/resume with native AX lifecycle reconciliation APIs as they mature.
2. **Upstream `llm-d-router` native signaling & production-grade latency predictor**:
   - The optional TraceLab lookup predictor in `router-plugin/` is for offline/experimental comparisons only; static per-bucket quantiles cannot inspect command arguments inside `bash` or `exec_command` (`Precision = 0.3768` at `1500 ms`) [[3]](#ref-3) [[4]](#ref-4).
   - **Follow-up**: Integrate native cross-plane signaling and an online/ML latency predictor directly into upstream `llm-d-router` so selective KV offload/prewarm requires zero proxy hop.
3. **HBM-saturated DRAM reload benchmarking**:
   - On `4x H100 80GB` (`2x TP=2`), `peak_kv_cache_usage_perc` reached `35.44%` at `Concurrency = 12` (`55.67 GB` asynchronously mirrored GPU->CPU; `0` CPU->GPU reloads needed) [[5]](#ref-5).
   - **Follow-up**: Run higher-concurrency (`Concurrency >= 24`) or tighter HBM-cap benchmarks to measure live `CPU->GPU` KV reload stalls directly on GPU pods and verify upstream per-request selective offload enforcement (`selectivekv`, vLLM PR #55885) [[13]](#ref-13).

### Failure Modes & Operational Guardrails

- **`xplane` replay store saturation or eviction**: Bounded at `4,096` entries, `64 MiB` total cached payload (`--replay-max-bytes=67108864`), and `10 min` TTL (`xplane` `pkg/replay/store.go`). Completed entries evict oldest-first under pressure; `pending` entries are never evicted, returning `HTTP 503` (`ErrStoreFull`) rather than silently dropping an in-flight call. If an actor retries more than `10 min` after the response settles, the entry has expired and the retry executes a fresh inference call [[8]](#ref-8).
- **Retry storms on real upstream failures**: `cpo_retry_hook.py` strictly distinguishes suspend disconnects and `503 X-CPO-Suspended: true` from genuine `4xx`, `500`, and plain `503` errors, failing hard immediately on non-suspend errors and bounding suspend retries to `8` attempts / `120 s` [[15]](#ref-15).
- **Single-instance `xplane` replay state**: `replay.Store` is currently in-memory per `xplane` replica. Production HA deployments require sticky `X-Session-Id` routing to `xplane` replicas or a shared Redis/Spanner-backed response store.
- **Terminal session deletion**: Deletion is admin-only (`DELETE /v1alpha/sessions/{id}`), and it cancels the session's lingering KV prewarm timer. `POST /v1/sessions/{id}/state` with `delete` returns `HTTP 403` on the data plane. The lifecycle transition table treats `delete` as terminal, and illegal transitions return `HTTP 409 Conflict` [[8]](#ref-8).

---

## Appendix: Supporting Data & Verification Inventory

<details>
<summary>Appendix A: Top-15 TraceLab Tool Latencies (Train vs. Held-Out Test Split)</summary>

Source: `bench/results/predictor_accuracy.json` key `holdout_evaluation.tool_predictor.top_tools_train_vs_test` (`100` train sessions / `3,544` tool calls vs. `100` test sessions / `3,269` tool calls) [[4]](#ref-4).

| Tool Name | Train Count | Train Mean (ms) | Train p50 (ms) | Train p75 (ms) | Train p90 (ms) | Test Count | Test p50 (ms) | Test p75 (ms) | Test p90 (ms) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `exec_command` | 1,185 | 1,101.67 | 313.0 | 608.0 | 1,209.6 | 1,090 | 278.0 | 1,100.5 | 2,328.6 |
| `bash` | 922 | 20,912.65 | 135.5 | 2,004.0 | 13,579.6 | 918 | 128.5 | 1,911.75 | 9,665.2 |
| `read` | 515 | 156.87 | 26.0 | 74.5 | 225.8 | 642 | 20.0 | 34.75 | 241.6 |
| `write_stdin` | 262 | 5,212.66 | 91.5 | 5,002.0 | 12,426.5 | 102 | 1,013.0 | 5,004.25 | 12,330.4 |
| `edit` | 129 | 20,716.85 | 50.0 | 125.0 | 9,284.0 | 147 | 36.0 | 52.5 | 85.0 |
| `shell_command` | 114 | 52.72 | 44.5 | 82.0 | 90.7 | 78 | 37.0 | 95.75 | 6,437.9 |
| `exec` | 82 | 2,887.23 | 1,578.0 | 3,667.75 | 6,066.2 | 1 | 1,132.0 | 1,132.0 | 1,132.0 |
| `apply_patch` | 71 | 4,837.82 | 50.0 | 697.0 | 1,124.0 | 45 | 20.0 | 3,544.0 | 61,155.0 |
| `shell` | 45 | 0.18 | 0.0 | 0.0 | 1.0 | 10 | 0.0 | 0.0 | 1.0 |
| `taskupdate` | 42 | 33.10 | 22.5 | 39.75 | 67.3 | 14 | 18.0 | 20.5 | 24.7 |
| `write` | 40 | 831.55 | 50.5 | 1,043.0 | 1,083.7 | 43 | 43.0 | 624.0 | 59,416.8 |
| `taskcreate` | 21 | 33.95 | 18.0 | 28.0 | 97.0 | 11 | 19.0 | 27.5 | 64.0 |
| `webfetch` | 21 | 20,082.29 | 6,998.0 | 25,063.0 | 33,714.0 | 37 | 5,487.0 | 7,079.0 | 13,440.2 |
| `toolsearch` | 18 | 309.06 | 4.0 | 5.0 | 24.8 | 10 | 4.5 | 5.0 | 8.0 |
| `websearch` | 13 | 14,038.00 | 10,128.0 | 16,561.0 | 22,897.0 | 24 | 9,115.5 | 25,462.25 | 46,398.4 |

</details>

<details>
<summary>Appendix B: Plane A Suspend Threshold Sweep (gRPC vs. HTTP/CLI)</summary>

Source: `bench/results/ablation_results.json` key `sensitivity.plane_a_suspend_threshold_sweep` (`plane_a_actor_only` arm, `predictor_mean` timer) [[3]](#ref-3). Because causal LLM predictions exceed `1500 ms` for all `2,330` test rounds, results are flat across `500` to `1500 ms` and begin filtering short rounds at `2500 ms` and `5000 ms`.

| Profile | Threshold (ms) | Suspends (/2,330) | Actor vCPU Saved | Prewarm Hit Rate | Mean Wake Stall (ms) | Net Turn OH |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `grpc_control_plane` | 500 | 2,330 | 38.80% | 25.54% | 216.06 | +1.180% |
| `grpc_control_plane` | 1,000 | 2,330 | 38.80% | 25.54% | 216.06 | +1.180% |
| `grpc_control_plane` | 1,500 | 2,330 | 38.80% | 25.54% | 216.06 | +1.180% |
| `grpc_control_plane` | 2,500 | 2,311 | 38.74% | 25.40% | 214.80 | +1.173% |
| `grpc_control_plane` | 5,000 | 2,061 | 37.51% | 24.60% | 194.18 | +1.061% |
| `cli_http_wake` | 500 | 2,330 | 35.37% | 25.54% | 581.48 | +3.176% |
| `cli_http_wake` | 1,000 | 2,330 | 35.37% | 25.54% | 581.48 | +3.176% |
| `cli_http_wake` | 1,500 | 2,330 | 35.37% | 25.54% | 581.48 | +3.176% |
| `cli_http_wake` | 2,500 | 2,311 | 35.33% | 25.40% | 579.01 | +3.162% |
| `cli_http_wake` | 5,000 | 2,061 | 34.48% | 24.60% | 526.83 | +2.877% |

</details>

<details>
<summary>Appendix C: Standalone POC Component & Verification Inventory</summary>

| Component | Path | Verification |
| :--- | :--- | :--- |
| Go `router-plugin` + proxy binary (POC-only predictor) | `../../shared/go/tracelab/`, `router-plugin/{predictor.go,epp_plugin.go,Dockerfile,cmd/router-predictor-proxy/main.go}` | `go test -race -count=1 ./...` in `router-plugin/`; deployed live in `xplane-bench` for the 12-cell GKE sweep [[5]](#ref-5) [[19]](#ref-19) |
| Shared `xplane` (Phase 2 Topology 1) | `xplane` (`commit b476628`, `--infer-mode=direct-sync --in-actor-replay=true --actor-backend=ateapi-grpc --prewarm-mode=frame1 --unconditional-suspend --admin-addr=:9090`) | Deployed live in `xplane-bench` on GKE: 6-cell H100 capacity sweep (`100%` session completion at `Concurrency = 4, 8, 12`, `0` duplicate LLM calls, `0` breaker opens, `cleanup_errors = []`) and live AX `hermes-ax-cpo` (`27/27` streamed requests, `9/9` replays, `0` errors) [[5]](#ref-5) |
| Live GKE benchmark driver & chart scripts | `bench/{run_live_gke_capacity_bench.py,generate_live_gke_charts.py,results/live_gke_capacity_results.json}` | 6 live GKE cells recorded with zero mocks (`xplane-bench-pool` + `4x H100 80GB` `2x TP=2` `Qwen/Qwen3-32B`, `vLLM v0.34.0`); both charts rendered strictly from raw JSON and visually verified [[5]](#ref-5) [[7]](#ref-7) |
| In-actor retry hook | `actor-shim/{cpo_retry_hook.py,sitecustomize.py,test_cpo_retry_hook.py}` | `pytest actor-shim/test_cpo_retry_hook.py -v` (21/21 passed, including `socket.gethostname()` AX fallback) [[19]](#ref-19) |
| Headless Session Router (Part 1) + Grafana dashboard | `../always-on-sandboxed-agent/session-router/{server.py,test_server.py,Dockerfile,requirements.txt}`, `deploy/observability/grafana-cross-plane-dashboard.json` | Part 1 `pytest` suite (`session-router/test_server.py`) + Grafana JSON validation [[16]](#ref-16) [[19]](#ref-19) |
| Offline TraceLab ablation & chart generator | `bench/{run_tracelab_ablation.py,test_ablation.py,generate_charts.py}` | `pytest bench/test_ablation.py -v` (12/12 passed, including `>=` boundary and split-causality invariants) [[19]](#ref-19) |
| GKE manifests & deploy | `router-plugin/Dockerfile`, `deploy/{01-router-predictor.yaml,02-cpo.yaml,deploy.sh}` (layered on `../always-on-sandboxed-agent/deploy/`) | `bash -n deploy/deploy.sh` exit 0; `./deploy/deploy.sh --dry-run` exit 0 with zero unresolved template variables [[17]](#ref-17) [[19]](#ref-19) |

</details>

---

## References

Every bracketed marker in this report points to one entry below. Each entry carries a provenance label:

- **[LIVE-GKE]**: Live end-to-end measurement on GKE (`gke-reference-cluster`, `europe-west4-a`) with zero mocks and zero stubs.
- **[DATA]**: TraceLab `v0.0.2` dataset statistic, read from the dataset or its profile.
- **[REPLAY]**: Output of the deterministic offline trace-driven replay. It is a simulation, not a live measurement.
- **[GKE]**: Earlier GKE lifecycle constant reported as a live measurement. The entry states whether a raw log was found.
- **[MODEL]**: Modeling assumption or model-config constant.
- **[CODE]**: Source code, manifest, or design doc citation.
- **[AUDIT]**: Value recomputed or command re-run during verification.

Relative paths are rooted at the demo directory (`demos/cross-plane-always-on-agent/`), with Part 1 base components referenced under `../always-on-sandboxed-agent/`.

1. <a id="ref-1"></a>**[DATA] TraceLab `v0.0.2` replay subset.** `replay_sessions.jsonl` (`sha256 47c35596add1b26f1b0fc500f77ac0ee4857e9382d9c7e91130f56d9d7432564`; 200 sessions = 132 Claude + 68 Codex; 5,080 rounds; 6,813 tool calls; derived from <https://github.com/uw-syfi/TraceLab/releases/tag/v0.0.2>). Statistics come from `tracelab_profile.json` in the same dataset directory: `replay_subset.input_tokens_total.{p50,p90,max}` = `58615.0 / 134439.7 / 462569.0`, `replay_subset.tool_wall_latency_ms.{p75,p90,p99}` = `818.0 / 4652.4 / 128769.04`, and `replay_subset.selection_criteria` (seed `20261208`, 5 to 100 rounds, proportional by provider). Percentiles use linear interpolation.
2. <a id="ref-2"></a>**[DATA] TraceLab `v0.0.2` full-corpus profile.** Same `tracelab_profile.json`: `dataset.total_sessions` = `8058`, `dataset.total_rounds` = `665453`, `tokens.input_tokens_total.p50` = `132092.0`, `tokens.prefix_hit_ratio_round_gt_0.p50` = `0.992` (mean `0.948`).
3. <a id="ref-3"></a>**[REPLAY] `bench/results/ablation_results.json`** (generated `2026-12-14T15:54:56Z` by `bench/run_tracelab_ablation.py`). Keys used: `provenance.*`, `physics_constants.*`, `profiles.{grpc_control_plane,cli_http_wake}.arms.{baseline,plane_a_actor_only,plane_b_kv_only,combined_cross_plane,oracle_upper_bound}`, `sensitivity.plane_a_suspend_threshold_sweep`, `sensitivity.plane_b_kv_offload_threshold_sweep`, `sensitivity.prewarm_strategy_comparison`, and `provider_breakdown_grpc`. Derived values: "% of Oracle" is `(baseline - arm) / (baseline - oracle)` on raw vCPU-s or GiB-s, not a ratio of rounded percentages. The `44.41%` active share is `(active_actor_sec - tool seconds) / LLM seconds` = `(26,111.70 - 12,888.25) / 29,774.61`. Net-of-coupling savings subtract `cross_plane_kv_stall_actor_vcpu_sec` or `cross_plane_wake_stall_hbm_gib_sec` from the saved totals.
4. <a id="ref-4"></a>**[REPLAY] `bench/results/predictor_accuracy.json`** (same run). Keys used: `holdout_evaluation.llm_predictor.{regression_mean_estimator,regression_p50_estimator,bucket_level_usage,suspend_classification_by_threshold}` and `holdout_evaluation.tool_predictor.{regression_p75_estimator,regression_p50_estimator,kv_offload_classification_by_threshold,top_tools_train_vs_test}`.
5. <a id="ref-5"></a>**[LIVE-GKE] `bench/results/live_gke_capacity_results.json`** (recorded `2026-12-22T04:42:28Z` on GKE cluster `gke-reference-cluster`, `europe-west4-a`, atespace `xplane-bench`). Keys used: `xplane_architecture`, `fixed_pool`, `vllm_backend`, `parameters`, and all 6 `cells[*]` entries (`concurrency`, `arm`, `sessions_*`, `turns_*`, `failure_breakdown`, `wall_time_sec`, `user_throughput_*`, `turn_latency_*`, `ttft_*`, `peak_*_actors`, `mean_running_actors`, `xplane_deltas.*`, `vllm_deltas.*`, `cleanup_errors`). Zero mocks, zero stubs, zero `ateapi-http-bridge`, zero `router-predictor-proxy`: live `atenet-router` -> `ateworker-gvisor` (`xplane-bench-pool`, 4 fixed slots) -> single-container Phase 2 `xplane` (`ateapi-grpc`, `frame1`, `--unconditional-suspend`, split breakers) -> `agent-substrate-epp` -> `2x gpu-vllm-decode` (`4x NVIDIA H100 80GB HBM3`, `2x TP=2`, `Qwen/Qwen3-32B`, `docker.io/vllm/vllm-openai:v0.34.0`, `OffloadingConnector`, `300 GiB` Host-DRAM per pod).
6. <a id="ref-6"></a>**[CODE] `bench/run_tracelab_ablation.py`.** Physics constants `:39-66`, lifecycle profiles `:94-111`, percentile `:114-129`, split `:172-201`, LLM timing `:204-216`, Frame-1 fraction `:219-242`, `CausalTraceLabPredictor` `:296-471`, Plane A simulator `:637-706`, Plane B simulator `:709-767`, arm metrics `:770-1014`.
7. <a id="ref-7"></a>**[CODE] `bench/run_live_gke_capacity_bench.py` & `bench/generate_live_gke_charts.py`.** Live GKE benchmark driver and publication-grade chart generator reading strictly from `bench/results/live_gke_capacity_results.json`.
8. <a id="ref-8"></a>**[CODE] Shared `xplane` service**, Phase 2 commit `b476628` (upgrading commit `5be6240099fd589b35eebc094f8f25cb49ec4879`):
   - Direct gRPC `ActorPlane` (`--actor-backend=ateapi-grpc`, `pkg/cpo/ateapi_grpc.go`) with TLS CA / mTLS support and split suspend/resume circuit breakers exempting `ResourceExhausted`.
   - Streaming SSE Frame-1 prewarm (`--prewarm-mode=frame1`) and predictor-free unconditional suspend (`--unconditional-suspend`) in `cmd/xplane/main.go` and `pkg/cpo/topo1_flow.go`.
   - Replay store: `pkg/replay/store.go` (defaults `4096` entries / `64 MiB` / `10m` TTL, `ErrStoreFull`, `ScopeKey`, `ClaimOrWait`, eviction).
   - Routes, lifecycle, and policy: `pkg/cpo/orchestrator.go`, `pkg/protocol/types.go`, `pkg/policy/policy.go`.
   - Routes and lifecycle: `pkg/cpo/orchestrator.go:1033-1082` (routes), `:2653-2657` (data-plane `delete` returns `403`), `:2836-2871` (admin delete), `:3591-3592` (`409` mapping).
   - Protocol: `pkg/protocol/types.go` (headers `:21-40`, default thresholds `:52-53`, prewarm modes `:118-122`, session states `:160-163`, `KVTier` `:201-204`).
   - Suspend comparator: `pkg/policy/policy.go:864` (skips when `waitEstMs < threshold`). The replay benchmark matches this `>=` boundary (`bench/run_tracelab_ablation.py:677`).
9. <a id="ref-9"></a>**[CODE] Agent Substrate.** `https://github.com/agent-substrate/substrate` commit `b34fbee742906494b5eb4f1f36987176bf8770a4` (`v1.0.0`), `cmd/ateworker-gvisor/main.go:850` inside `CheckpointWorkload`. `Tunnel.Deactivate` (`internal/atunnel/tunnel.go`) deactivates ingress and egress. `egress.Proxy.Deactivate` (`internal/atunnel/egress/egress.go`) cancels and drains the actor's CONNECT streams.
10. <a id="ref-10"></a>**[GKE] Actor lifecycle constants.** Source of record: `ablation_results.json` keys `physics_constants.actor_plane.profiles.{grpc_control_plane,cli_http_wake}` (code: `bench/run_tracelab_ablation.py:94-111`). `b34fbee7` is the Agent Substrate commit in [9]. `poc-ab-51ea` is the `llm-d-router` branch in [13]. Audit status: the raw GKE logs behind `64 / 93 ms` and `182 / 803 ms` are not committed to this repository, so both profiles are reported values used for offline modeling (`93 ms` reflects warm L1 resume calibrated to `gke-reference-cluster`). Under an earlier `rustfs` snapshot-sync configuration on GKE, `ResumeActor` took `1,769` to `2,318 ms` and a coordinated suspend took `2,122 ms`. The `200 ms` readiness margin is modeled.
11. <a id="ref-11"></a>**[MODEL] KV footprint.** `Qwen/Qwen3-32B` `config.json` (`https://huggingface.co/Qwen/Qwen3-32B`): `num_hidden_layers = 64`, `num_key_value_heads = 8`, `head_dim = 128`, BF16. `2 * 64 * 8 * 128 * 2 = 262,144 B/tok` (`ablation_results.json` key `physics_constants.kv_plane`). The same config sets `max_position_embeddings = 40,960`, which is below the replay median context. The constant is therefore a per-token footprint proxy for offline modeling.
12. <a id="ref-12"></a>**[MODEL] LLM timing and transfer constants.** `ablation_results.json` keys `physics_constants.llm_timing` (`120 ms`, `12,000 tok/s`, `0.002 ms/tok`, `50 tok/s`) and `physics_constants.kv_plane.pcie_gen5_{nominal,sustained}_gb_s`. No raw calibration artifact is committed here; nearest reference H200 KV-demotion measurement (`zai-org/GLM-5.2-FP8` on an `a3-ultragpu-8g` H200 node pool, concurrency 32) recorded TTFT p50 `1,088 ms`, TPOT p50 `31.9 ms`, and CPU-to-GPU restore of `3,981.52 GiB` in `159.81 s` (about `24.9 GiB/s`).
13. <a id="ref-13"></a>**[CODE] `llm-d-router` SessionControlAPI and selective KV.** Branch `poc/ab-51ea-session-kv-substrate` (HEAD `ef010262`): SessionControlAPI routes in `pkg/epp/framework/plugins/requesthandling/sessioncontrol/api.go:51-55`. Selective KV requirement in `pkg/epp/framework/plugins/requesthandling/selectivekv/README.md:11-15` (vLLM PR `https://github.com/vllm-project/vllm/pull/55885`, minimum release `v0.31.0`). OffloadingConnector tiering reference config: `cpu_bytes_to_use = 322122547200` with `fs` secondary tier at `/mnt/nvme-cache`.
14. <a id="ref-14"></a>**[CODE] POC-only Router plugin.** `router-plugin/predictor.go` (constants `:9-14`, multi-tool factor fit `:252`, 3D lookup `:264`), `router-plugin/epp_plugin.go` (advisory headers `:20-27`, `DefaultEstOutputTokens` `:40`, output-token source `:270-320`), `router-plugin/cmd/router-predictor-proxy/main.go`. Scoped strictly to this POC experiment.
15. <a id="ref-15"></a>**[CODE] Actor shim.** `actor-shim/cpo_retry_hook.py`: headers `:53-57`, `CPORetryConfig` `:92-102`, `CallIdSequence` `:199`, `is_suspend_disconnect_error` `:323-347`, transports `:434` and `:501`, `aiohttp_post_with_cpo_retry` `:568`, `install_httpx_cpo_hook` `:725-834`.
16. <a id="ref-16"></a>**[CODE] Headless Session Router (Part 1), Symmetric Frontends, and Grafana.** `../always-on-sandboxed-agent/session-router/server.py` (OpenAI-compatible `GET /v1/models` and `POST /v1/chat/completions`, `X-Session-Id` actor mapping, SPIFFE mTLS `atenet-router` forwarding, `agent.tool.progress` / `hermes.tool.progress` SSE-to-Markdown delta translation, and `IdleSuspender`; zero custom HTML/JS/CSS or chat-transcript DB), `../always-on-sandboxed-agent/deploy/session-router.yaml`, `../always-on-sandboxed-agent/frontends/{adk-web,kagent,librechat}/` + `../../shared/frontends/`, and `deploy/observability/grafana-cross-plane-dashboard.json` (Grafana panels for `vLLM`, `llm-d` EPP, Agent Substrate, and `xplane` `/metrics`).
17. <a id="ref-17"></a>**[CODE] Deploy manifests.** `deploy/02-cpo.yaml` (single-container Phase 2 `xplane` using `--actor-backend=ateapi-grpc --prewarm-mode=frame1 --unconditional-suspend --in-actor-replay=true --infer-url=${CPO_INFER_URL}`), optional `deploy/01-router-predictor.yaml` (`--with-router-predictor`, gzipped dataset ConfigMap mount), `router-plugin/Dockerfile` (multi-stage distroless image built from repo root consuming `../../shared/go/tracelab`), `deploy/ax/{gateway-cpo-egress,actor-template-cpo-ax}.yaml.tmpl`, and `deploy/deploy.sh` (sources `../../shared/deploy/lib.sh`, layers Part 2 on top of `../always-on-sandboxed-agent/deploy/deploy.sh`, defaults `UPSTREAM_LLMD_URL=http://agent-substrate-epp.${LLMD_NAMESPACE}.svc.cluster.local:80`, `CPO_ACTOR_BACKEND=ateapi-grpc`, `ATE_GRPC_ENDPOINT=api.ate-system.svc:443`; `--dry-run` renders with `render_template` and fails hard on unresolved variables).
18. <a id="ref-18"></a>**[CODE] `xplane` Topology 1 & Async Architecture Docs.** `docs/architecture.md` and `examples/in-actor-replay/README.md` in the `xplane` repository.
19. <a id="ref-19"></a>**[AUDIT] Verification re-runs.** `make index && make validate` (0 issues), `make -C demos/cross-plane-always-on-agent verify` (`go test -race -count=1 ./...` in `router-plugin/`, `pytest actor-shim/test_cpo_retry_hook.py` 21/21 pass, `bench/test_ablation.py` pass, standalone and stacked `--with-base --dry-run` across `substrate` + `ax` and all 3 frontends, JSON and SPDX checks). The test-split LLM latency statistics (`6,178.97 / 24,955.07 / 12,778.80 ms`, `29,774.61 s`) were recomputed from the dataset with `compute_round_llm_timing`.
20. <a id="ref-20"></a>**[CODE] Cross-Plane Always-On Agent Co-Design Contracts.** Plain-prose reference to the `llm-d` / Agent Substrate cross-plane co-design discussion and shared dual-plane coordination contracts realized across the disaggregated North Star design and this co-located Topology 1 implementation for unmodified off-the-shelf agent harnesses (Hermes Agent, OpenCode); see also the public `xplane` architecture specification in [[18]](#ref-18).
