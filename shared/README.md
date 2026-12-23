# Shared Assets & Utilities

This directory follows the **Rule of Two** from [DEMOS-POLICY.md](../DEMOS-POLICY.md):

- **Do not** build a shared demo runtime or frontend shell speculatively. Each demo under `demos/<slug>/` should stay self-contained and free to use whatever stack fits best.
- **Do** place official logos, reusable artwork, or small helper modules here once **two or more demos** actively depend on them.

## Contents

| Path | Purpose | Consumers |
| :--- | :--- | :--- |
| `assets/` | Official `llm-d` and ecosystem SVG marks. See [assets/README.md](assets/README.md). | All demos |
| `ai-gateway/kong/` | Kong AI Gateway (`kong/ingress v0.24.0`, Kong `v3.9.3` DB-less + KIC `v3.5.0`) values, Gateway API manifests, `ai-proxy`, Bearer-to-apikey `pre-function`, `key-auth`, and `rate-limiting`. | Agent Substrate demos (`#4`-`#7`) |
| `ai-gateway/litellm/` | LiteLLM Proxy (`litellm-helm 1.94.1`, `litellm-database:v1.90.2`) Helm values with header forwarding plus standalone PostgreSQL `16` and Redis `7.4-alpine` manifests. | Agent Substrate demos (`#4`-`#7`) |
| `deploy/lib.sh` | Shell helpers (`normalize_image_registry`, `require_frontend`, `render_template`, `install_kagent_helm`, `uninstall_kagent_helm`, `sync_tracelab_configmap`, `validate_ai_gateway`, `ai_gateway_upstream_url`, `deploy_ai_gateway`, `teardown_ai_gateway`). | Agent Substrate demos (`#4`-`#7`) |
| `frontends/librechat/base.yaml` | Parameterized MongoDB PVC/Deployment/Service + LibreChat Deployment/Service base manifest. | `always-on-sandboxed-agent`, `disaggregated-coding-agent` |
| `frontends/kagent/values-base.yaml` | Common `kagent` `v0.10.7` Helm values with bundled Postgres and stock cluster agents disabled. | `always-on-sandboxed-agent`, `disaggregated-coding-agent` |
| `go/tracelab/` | Pure-stdlib Go 1.23 module (`github.com/llm-d-incubation/llm-d-demos/shared/go/tracelab`) for TraceLab loading, train/test splitting, analytical LLM latency, tool classification, and wait estimation. | `cross-plane-always-on-agent`, `cross-plane-disaggregated-agent` |
| `docs/ai-gateway-guide.md` | Symmetric architecture, header-forwarding, and deployment guide for placing Kong AI Gateway or LiteLLM Proxy in front of `llm-d`. | Agent Substrate demos (`#4`-`#7`) |
| `docs/upstream-prerequisites.md` | Canonical links and checklist for upstream `llm-d/llm-d`, `agent-substrate/substrate`, `ai-on-gke/substrate-gke`, and `agent-substrate/env` prerequisites. | Agent Substrate demos (`#4`-`#7`) |
