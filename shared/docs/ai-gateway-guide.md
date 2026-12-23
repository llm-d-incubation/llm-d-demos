<!-- SPDX-License-Identifier: Apache-2.0 -->
# AI Model Gateway Integration Guide (`Kong` & `LiteLLM` in Front of `llm-d`)

Place an **AI Model Gateway** in front of `llm-d` when agent workloads need multi-tenant governance without bloating the inference router. `llm-d` Endpoint Picker (`EPP`) stays focused on KV-cache-aware scheduling, prefix-cache locality, and latency-aware routing. The AI Model Gateway handles authentication, virtual keys, rate limiting, token accounting, and multi-model or external-provider routing.

This repository treats **Kong AI Gateway** and **LiteLLM Proxy** as symmetric first-class options backed by the official upstream `llm-d` integration guides:

- **Kong AI Gateway upstream guide:** [`https://llm-d.ai/docs/operations/integrations/kong`](https://llm-d.ai/docs/operations/integrations/kong)
- **LiteLLM Proxy upstream guide:** [`https://llm-d.ai/docs/operations/integrations/litellm`](https://llm-d.ai/docs/operations/integrations/litellm)

## Why Layer an AI Model Gateway in Front of `llm-d`?

| Layer | Responsibility | Not Its Job |
| :--- | :--- | :--- |
| **AI Model Gateway (`Kong` or `LiteLLM`)** | API key auth, scoped virtual keys, per-tenant budgets, RPM/TPM rate limits, token accounting, external provider fallback | GPU KV-cache indexing, vLLM prefix-cache scoring, replica queue scheduling |
| **`llm-d` Inference Router (`agent-substrate-epp`)** | Prefix-cache-aware pod selection, session affinity (`X-Session-Id`), priority flow control (`x-llm-d-inference-objective`) | Tenant API keys, billing budgets, external SaaS model routing |

## Request Path

```text
Agent / Harness / Frontend
  |  Authorization: Bearer <key>
  |  X-Session-Id: <session>
  |  x-llm-d-inference-objective: <tier>
  v
AI Model Gateway (optional)
  - Kong:    http://kong-gateway-proxy.<gw-ns>.svc.cluster.local:80/v1
  - LiteLLM: http://litellm.<gw-ns>.svc.cluster.local:4000/v1
  |  Forwards X-Session-Id, X-Agent-Session-Id, x-llm-d-inference-objective
  |  Strips client credential (Kong hide_credentials / LiteLLM api_key: "none")
  v
llm-d Inference Router (agent-substrate-epp)
  http://agent-substrate-epp.<llmd-ns>.svc.cluster.local:80/v1
  |  Prefix-cache-aware & session-aware scheduling
  v
vLLM Model Servers (Qwen/Qwen3-32B)
```

## Symmetric Comparison: Kong vs. LiteLLM

| Dimension | Kong AI Gateway (`--ai-gateway kong`) | LiteLLM Proxy (`--ai-gateway litellm`) |
| :--- | :--- | :--- |
| **Upstream Guide** | [llm-d.ai Kong Integration](https://llm-d.ai/docs/operations/integrations/kong) | [llm-d.ai LiteLLM Integration](https://llm-d.ai/docs/operations/integrations/litellm) |
| **Helm Chart & Versions** | `kong/ingress v0.24.0`, Kong `v3.9.3` (DB-less), KIC `v3.5.0`, Gateway API `v1.2.1` | `oci://ghcr.io/berriai/litellm-helm 1.94.1`, `ghcr.io/berriai/litellm-database:v1.90.2` |
| **State & Dependencies** | Stateless DB-less (Kubernetes CRDs only; optional Redis for distributed rate limits) | PostgreSQL `16` StatefulSet (keys/budgets) + Redis `7.4-alpine` (router limits) |
| **In-Cluster OpenAI Base URL** | `http://kong-gateway-proxy.<gw-ns>.svc.cluster.local:80/v1` | `http://litellm.<gw-ns>.svc.cluster.local:4000/v1` |
| **Client Auth Header** | `Authorization: Bearer <key>` (translated to `apikey` via `pre-function`) or `apikey: <key>` | `Authorization: Bearer <key>` (master key or `/key/generate` virtual keys) |
| **Header Forwarding to `llm-d`** | Passes `X-Session-Id`, `X-Agent-Session-Id`, `x-llm-d-inference-objective` by default | Enabled via `general_settings.forward_client_headers_to_llm_api: true` |
| **Best Fit** | Kubernetes-native Gateway API control plane, zero database footprint | Self-service virtual keys, per-key spend budgets, token cost accounting |

## Auth Symmetry & Header Forwarding

OpenAI SDKs and agent harnesses (`Hermes`, `OpenCode`, `adk-web`, `kagent`, `LibreChat`, `Codex`) send `Authorization: Bearer <key>` and expect `/v1/chat/completions` and `/v1/models` under one `baseURL`.

1. **Kong Bearer parity (`shared/ai-gateway/kong/auth-and-ratelimit.yaml`):** Kong's `key-auth` plugin reads `apikey` directly and does not strip a `Bearer ` prefix from `Authorization`. Our shared manifest attaches `KongPlugin/bearer-to-apikey` (`pre-function`, priority `1000000`) ahead of `key-auth` (`1250`) to move `Authorization: Bearer <key>` into `apikey` and clear `Authorization` (preventing client key leakage upstream). `key-auth` then validates the consumer and hides `apikey` upstream (`hide_credentials: true`).
2. **Kong OpenAI path parity (`shared/ai-gateway/kong/httproute.yaml`):** Mounts `HTTPRoute` rules at `/v1/chat/completions` (`ai-proxy`) and `/v1/models` (`request-termination` behind `key-auth` + `rate-limiting`), so OpenAI clients point at `.../v1` with zero URL rewrites. `ai-proxy.yaml` sets explicit `:80` on `upstream_url` so Kong's `openai` driver never defaults to `:443`.
3. **LiteLLM header forwarding (`shared/ai-gateway/litellm/values.yaml`):** LiteLLM drops custom client headers by default. Setting `general_settings.forward_client_headers_to_llm_api: true` preserves `X-Session-Id`, `X-Agent-Session-Id`, and `x-llm-d-inference-objective` across `hosted_vllm/${MODEL_NAME}` calls to `agent-substrate-epp`.

## Shared Manifests & Deploy Helpers

- **Kong manifests:** [`shared/ai-gateway/kong/`](../ai-gateway/kong/README.md) (`values.yaml`, `gateway.yaml`, `ai-proxy.yaml`, `auth-and-ratelimit.yaml`, `httproute.yaml`)
- **LiteLLM manifests:** [`shared/ai-gateway/litellm/`](../ai-gateway/litellm/README.md) (`postgres.yaml`, `redis.yaml`, `values.yaml`)
- **Shell helpers (`shared/deploy/lib.sh`):**
  - `validate_ai_gateway <value> [usage_fn]`: enforces `none|kong|litellm` and fails fast on any other value.
  - `ai_gateway_upstream_url <gw> <gw_ns> <llmd_ns>`: resolves the canonical OpenAI `/v1` base URL (`agent-substrate-epp:80/v1`, `kong-gateway-proxy:80/v1`, or `litellm:4000/v1`).
  - `ai_gateway_host <gw> <gw_ns> <llmd_ns>` and `ai_gateway_port <gw>`: return the target Service hostname and port (`80` or `4000`) for sandbox egress policies and AX Gateways.
  - `deploy_ai_gateway` and `teardown_ai_gateway`: idempotent install/uninstall wrappers for both Kong and LiteLLM.

## Deploy & Verify

### Option A: Deploy Kong AI Gateway

```bash
export AI_GATEWAY_NAMESPACE="${AI_GATEWAY_NAMESPACE:-ai-gateway}"
export LLMD_NAMESPACE="${LLMD_NAMESPACE:-llm-d-agent-substrate}"
export MODEL_NAME="${MODEL_NAME:-Qwen/Qwen3-32B}"
export AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY:-$(openssl rand -hex 24)}"

source shared/deploy/lib.sh
deploy_ai_gateway --gateway kong \
  --namespace "${AI_GATEWAY_NAMESPACE}" \
  --llmd-namespace "${LLMD_NAMESPACE}" \
  --model "${MODEL_NAME}" \
  --api-key "${AI_GATEWAY_API_KEY}"
```

Verify through `svc/kong-gateway-proxy` (`:80`):

```bash
kubectl -n "${AI_GATEWAY_NAMESPACE}" port-forward svc/kong-gateway-proxy 18081:80 >/dev/null &
PF_PID=$!
sleep 2

curl -sf http://127.0.0.1:18081/v1/models \
  -H "Authorization: Bearer ${AI_GATEWAY_API_KEY}"

curl -sf http://127.0.0.1:18081/v1/chat/completions \
  -H "Authorization: Bearer ${AI_GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -H "X-Session-Id: gw-smoke-kong" \
  -H "x-llm-d-inference-objective: premium-traffic" \
  -d "{\"model\":\"${MODEL_NAME}\",\"messages\":[{\"role\":\"user\",\"content\":\"Reply with OK.\"}],\"max_tokens\":16}"

kill "${PF_PID}"
```

### Option B: Deploy LiteLLM Proxy

```bash
export AI_GATEWAY_NAMESPACE="${AI_GATEWAY_NAMESPACE:-ai-gateway}"
export LLMD_NAMESPACE="${LLMD_NAMESPACE:-llm-d-agent-substrate}"
export MODEL_NAME="${MODEL_NAME:-Qwen/Qwen3-32B}"
export AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY:-$(openssl rand -hex 24)}"
export LITELLM_DB_PASSWORD="${LITELLM_DB_PASSWORD:-$(openssl rand -hex 24)}"

source shared/deploy/lib.sh
deploy_ai_gateway --gateway litellm \
  --namespace "${AI_GATEWAY_NAMESPACE}" \
  --llmd-namespace "${LLMD_NAMESPACE}" \
  --model "${MODEL_NAME}" \
  --api-key "${AI_GATEWAY_API_KEY}"
```

Verify through `svc/litellm` (`:4000`):

```bash
kubectl -n "${AI_GATEWAY_NAMESPACE}" port-forward svc/litellm 18082:4000 >/dev/null &
PF_PID=$!
sleep 2

curl -sf http://127.0.0.1:18082/v1/models \
  -H "Authorization: Bearer ${AI_GATEWAY_API_KEY}"

curl -sf http://127.0.0.1:18082/v1/chat/completions \
  -H "Authorization: Bearer ${AI_GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -H "X-Session-Id: gw-smoke-litellm" \
  -H "x-llm-d-inference-objective: premium-traffic" \
  -d "{\"model\":\"${MODEL_NAME}\",\"messages\":[{\"role\":\"user\",\"content\":\"Reply with OK.\"}],\"max_tokens\":16}"

kill "${PF_PID}"
```

## Teardown

```bash
source shared/deploy/lib.sh
teardown_ai_gateway --gateway <kong|litellm> --namespace "${AI_GATEWAY_NAMESPACE}"
```
