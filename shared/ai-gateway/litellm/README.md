<!-- SPDX-License-Identifier: Apache-2.0 -->
# LiteLLM Proxy Manifests for `llm-d`

Deploy LiteLLM Proxy (`oci://ghcr.io/berriai/litellm-helm 1.94.1`, `ghcr.io/berriai/litellm-database:v1.90.2`) backed by standalone PostgreSQL `16` and Redis `7.4-alpine` in front of `agent-substrate-epp`. Follows the upstream [`llm-d` LiteLLM integration guide](https://llm-d.ai/docs/operations/integrations/litellm).

## Files

| File | Purpose |
| :--- | :--- |
| `postgres.yaml` | PostgreSQL `16` StatefulSet (`10Gi` PVC) and headless `Service/postgres:5432`. |
| `redis.yaml` | Redis `7.4-alpine` Deployment and `Service/redis:6379`. |
| `values.yaml` | Parameterized Helm values routing `hosted_vllm/${MODEL_NAME}` to `agent-substrate-epp.${LLMD_NAMESPACE}.svc.cluster.local:80/v1` with `forward_client_headers_to_llm_api: true`. |

## Quick Deploy

Use the shared helper from `shared/deploy/lib.sh`:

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

## Mint a Scoped Virtual Key (Optional)

Use the master key (`AI_GATEWAY_API_KEY`) only for admin operations; issue per-agent or per-tenant virtual keys via `/key/generate`:

```bash
kubectl -n "${AI_GATEWAY_NAMESPACE}" port-forward svc/litellm 18082:4000 >/dev/null &
PF_PID=$!
sleep 2

curl -sf -X POST http://127.0.0.1:18082/key/generate \
  -H "Authorization: Bearer ${AI_GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -d "{\"models\":[\"${MODEL_NAME}\"],\"max_budget\":10.0,\"rpm_limit\":60,\"user_id\":\"demo-agent\"}"
```

## Verify

```bash
curl -sf http://127.0.0.1:18082/v1/models \
  -H "Authorization: Bearer ${AI_GATEWAY_API_KEY}"

curl -sf http://127.0.0.1:18082/v1/chat/completions \
  -H "Authorization: Bearer ${AI_GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -H "X-Session-Id: verify-litellm-1" \
  -d "{\"model\":\"${MODEL_NAME}\",\"messages\":[{\"role\":\"user\",\"content\":\"Reply with OK.\"}],\"max_tokens\":16}"

kill "${PF_PID}"
```

## Teardown

```bash
source shared/deploy/lib.sh
teardown_ai_gateway --gateway litellm --namespace "${AI_GATEWAY_NAMESPACE}"
```
