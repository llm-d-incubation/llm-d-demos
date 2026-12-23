# llm-d Demos

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

Community catalog of interactive demos, live-stage applications, and zero-cluster simulators showcasing [llm-d](https://github.com/llm-d/llm-d) capabilities on Kubernetes.

- Looking for **production deployment recipes**? See [llm-d/llm-d/guides](https://github.com/llm-d/llm-d/tree/main/guides).
- Looking for **interactive demos, booth apps, and visual scenarios**? You are in the right place.

---

## Demo Catalog

<!-- catalog:start -->
| Demo | Capabilities | Local Simulator | Live Reference Stack | Status |
| :--- | :--- | :--- | :--- | :--- |
| [**Agentic Serving Fleet**](demos/agentic-serving-fleet/README.md)<br>Interactive 5-screen dashboard and live cluster harness showing 1,000 stateful Hermes agents behind llm-d prefix-cache routing, priority flow control, and 3-tier KV cache offloading across heterogeneous accelerators. | `precise-prefix-cache-routing`, `flow-control`, `tiered-prefix-cache`, `heterogeneous-accelerators` | Yes (`make sim DEMO=agentic-serving-fleet`) | GKE 1.34+ with Agent Substrate (TPU v7x Ironwood, NVIDIA Blackwell / G4 GPUs) | Active |
| [**Cloud-Hosted Always-On Sandboxed Agent**](demos/always-on-sandboxed-agent/README.md)<br>Headless session-router with symmetric pluggable frontends (Google ADK Web, kagent A2A, and LibreChat MIT), per-session gVisor sandboxes via Agent Substrate, unmodified coding harnesses (Hermes Agent and OpenCode), automatic idle actor suspend/resume, and self-hosted open-weight models behind llm-d. | `session-aware-routing`, `precise-prefix-cache-routing`, `agentic-api`, `pod-snapshot` | No | GKE 1.37+ with Agent Substrate (ate-api, atenet-router, atenet-egress, gVisor runsc) (NVIDIA H100 / A100-80GB GPUs, TPU v7x (optional GKE overlay)) | Experimental |
| [**Cross-Plane Always-On Agent Optimization**](demos/cross-plane-always-on-agent/README.md)<br>Delta overlay on demos/always-on-sandboxed-agent/ adding cross-plane coordination between Agent Substrate and llm-d via single-container xplane (direct ateapi-grpc mid-LLM actor suspend/replay, streaming SSE Frame-1 prewarm, split suspend/resume breakers, and optional TraceLab latency predictor proxy) plus an in-actor retry hook to serve 2x-3x more concurrent coding sessions on fixed hardware. | `predicted-latency-routing`, `precise-prefix-cache-routing`, `tiered-prefix-cache`, `session-aware-routing`, `agentic-api`, `pod-snapshot` | No | GKE 1.32+ with Agent Substrate (fixed 4-slot ateworker-gvisor pool) + single-container xplane CPO (ateapi-grpc + frame1) (4x NVIDIA H100 80GB HBM3 GPUs (2x TP=2 replicas)) | Experimental |
<!-- catalog:end -->

---

## Quickstart

List all available demos:

```bash
make list
```

Launch any demo that supports local simulation (no cluster or accelerators required):

```bash
make sim DEMO=<slug>
```

Validate schemas, hygiene checks, and catalog sync:

```bash
make validate
```

---

## Adding a New Demo

Every demo in this repository lives in its own self-contained directory under `demos/<slug>/` with its own stack, `Makefile`, `OWNERS`, `README.md`, and `demo.yaml`. Nothing at the repository root is tied to a single demo.

### For Human Contributors

1. Read [DEMOS-POLICY.md](DEMOS-POLICY.md) and [CONTRIBUTING.md](CONTRIBUTING.md).
2. Scaffold from the starter template:
   ```bash
   make new-demo SLUG=my-demo-name
   ```
3. Build your demo inside `demos/my-demo-name/` (local simulator mode strongly encouraged).
4. Regenerate the catalog and run validation:
   ```bash
   make index
   make validate
   ```
5. Open a PR with DCO-signed commits (`git commit -s`).

### For AI Coding Agents

Start with [AGENTS.md](AGENTS.md) (also linked from [CLAUDE.md](CLAUDE.md)) and follow the repo skills under `.agents/skills/`:

- [`.agents/skills/add-new-demo/SKILL.md`](.agents/skills/add-new-demo/SKILL.md): scaffold, implement, document, and register a new demo
- [`.agents/skills/validate-demos/SKILL.md`](.agents/skills/validate-demos/SKILL.md): verify schemas, hygiene, catalog sync, and offline simulator startup

---

## Ideas for Future Demos

Community contributions are welcome! Areas where interactive demos would complement existing [llm-d guides](https://github.com/llm-d/llm-d/tree/main/guides):

- **Prefill/Decode Disaggregation:** Live TTFT vs. ITL stability under long-prompt bursts comparing aggregated vs. disaggregated pools.
- **Session-Aware & Turn-Priority Routing:** Visualizing multi-turn conversation fairness and prefix affinity under mixed session depths.
- **Workload Variant Autoscaling (WVA):** Interactive scaling demo driven by EPP queue depth and KV pressure across heterogeneous pools.
- **Fast Model Actuation & Pod Snapshots:** Live cold-start and model-swapping comparison.
- **Multimodal & Omni Serving:** Interactive visual/audio request routing across specialized Encode, Prefill, and Decode pools.

---

## Governance & License

- **License:** [Apache License 2.0](LICENSE)
- **Code of Conduct:** [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
- **Security:** [SECURITY.md](SECURITY.md)
- **Commit Sign-off (DCO):** [PR_SIGNOFF.md](PR_SIGNOFF.md)
