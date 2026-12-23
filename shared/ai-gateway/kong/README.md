<!-- SPDX-License-Identifier: Apache-2.0 -->
# Kong AI Gateway Manifests for `llm-d`

Deploy Kong AI Gateway (`kong/ingress v0.24.0`, Kong Gateway `v3.9.3` DB-less, Kong Ingress Controller `v3.5.0`, Gateway API `v1.2.1`) in front of `agent-substrate-epp`. Follows the upstream [`llm-d` Kong integration guide](https://llm-d.ai/docs/operations/integrations/kong).

## Files

| File | Purpose |
| :--- | :--- |
| `values.yaml` | Static Helm values for `kong/ingress v0.24.0` (DB-less Kong `v3.9.3`, KIC `v3.5.0`, `ClusterIP` proxy on port `80`). |
| `gateway.yaml` | `GatewayClass/kong`, `Gateway/kong` (`:80`), and selector-less `Service/ai-placeholder` (fails closed with `503`). |
| `ai-proxy.yaml` | `KongPlugin/ai-proxy` (`route_type: llm/v1/chat`, `provider: openai`) targeting `agent-substrate-epp.${LLMD_NAMESPACE}.svc.cluster.local:80/v1/chat/completions`. |
| `auth-and-ratelimit.yaml` | `bearer-to-apikey` (`pre-function`), `key-auth`, `rate-limiting`, `/v1/models` `request-termination`, `Secret/llm-d-demo-apikey`, and `KongConsumer/llm-d-demo`. |
| `httproute.yaml` | Gateway API `HTTPRoute` objects for `/v1/chat/completions` and `/v1/models`. |

## Quick Deploy

Use the shared helper from `shared/deploy/lib.sh`, or apply manually:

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

## Verify

```bash
kubectl -n "${AI_GATEWAY_NAMESPACE}" port-forward svc/kong-gateway-proxy 18081:80 >/dev/null &
PF_PID=$!
sleep 2

curl -sf http://127.0.0.1:18081/v1/models \
  -H "Authorization: Bearer ${AI_GATEWAY_API_KEY}"

curl -sf http://127.0.0.1:18081/v1/chat/completions \
  -H "Authorization: Bearer ${AI_GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -H "X-Session-Id: verify-kong-1" \
  -d "{\"model\":\"${MODEL_NAME}\",\"messages\":[{\"role\":\"user\",\"content\":\"Reply with OK.\"}],\"max_tokens\":16}"

kill "${PF_PID}"
```

## Header & Auth Behavior

- **OpenAI Bearer symmetry:** `KongPlugin/bearer-to-apikey` moves `Authorization: Bearer <key>` into `apikey` and strips `Authorization` before `key-auth` runs, preventing gateway credentials from leaking upstream. Clients can pass either `Authorization: Bearer <key>` or `apikey: <key>`.
- **Session & routing headers:** Kong forwards `X-Session-Id`, `X-Agent-Session-Id`, and `x-llm-d-inference-objective` to `agent-substrate-epp` unchanged while `hide_credentials: true` strips `apikey`.

## Teardown

```bash
source shared/deploy/lib.sh
teardown_ai_gateway --gateway kong --namespace "${AI_GATEWAY_NAMESPACE}"
```
