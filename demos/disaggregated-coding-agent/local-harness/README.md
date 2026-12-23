# Stage 1: Local Native CLI Harness -> Remote Cloud Sandbox (`ate-env`)

Run an unmodified local coding CLI (**Codex CLI** or **OpenCode**) on your developer workstation with **zero web UI** and **zero custom bridges** while offloading:

- **LLM inference** directly to `agent-substrate-epp` (`http://127.0.0.1:18080/v1` via `kubectl port-forward`), or transparently through an optional AI Model Gateway (**Kong AI Gateway** on `:80` or **LiteLLM Proxy** on `:4000`; see [`../../../shared/docs/ai-gateway-guide.md`](../../../shared/docs/ai-gateway-guide.md), [Kong `llm-d` guide](https://llm-d.ai/docs/operations/integrations/kong), and [LiteLLM `llm-d` guide](https://llm-d.ai/docs/operations/integrations/litellm)).
- **Tool execution** over native Streamable HTTP MCP directly to `ate-env-api` (`http://127.0.0.1:18081/v1alpha/envs/${ENV_ID}/mcp`), which executes `shell`, `read_file`, and `write_file` inside an isolated Agent Substrate gVisor sandbox (`ate-env-guest`).

## Files

- `codex-config.toml`: Drop-in Codex CLI config pointing OpenAI inference at `http://127.0.0.1:18080/v1` (`env_key = "TOPO2_API_KEY"`) and remote MCP (`url = ...`) at `http://127.0.0.1:18081/v1alpha/envs/topo2-sandbox/mcp`.
- `opencode.json`: Drop-in OpenCode config pointing OpenAI inference at `http://127.0.0.1:18080/v1` (`apiKey: "{env:TOPO2_API_KEY}"`) and remote MCP (`"type": "remote"`) at `http://127.0.0.1:18081/v1alpha/envs/topo2-sandbox/mcp`.

## Quickstart

```bash
# 1. Port-forward inference (choose one) and upstream ate-env-api
# 1a. Default (direct to llm-d EPP):
kubectl -n "${LLM_NAMESPACE:-llm-d-agent-substrate}" \
  port-forward --address 127.0.0.1 svc/agent-substrate-epp 18080:80 &
# 1b. Optional Kong AI Gateway (:80):
# kubectl -n "${AI_GATEWAY_NAMESPACE:-ai-gateway}" \
#   port-forward --address 127.0.0.1 svc/kong-gateway-proxy 18080:80 &
# 1c. Optional LiteLLM Proxy (:4000):
# kubectl -n "${AI_GATEWAY_NAMESPACE:-ai-gateway}" \
#   port-forward --address 127.0.0.1 svc/litellm 18080:4000 &

kubectl -n "${ATE_ENV_NAMESPACE:-ate-env}" \
  port-forward --address 127.0.0.1 svc/ate-env-api 18081:7777 &

# 2. Create the target gVisor sandbox environment (once per ENV_ID)
SUBSTRATE_ENV_API=127.0.0.1:18081 ate-env create "${ENV_ID:-topo2-sandbox}"

# 3. Verify native Streamable HTTP MCP tools/list on ate-env-api
curl -fsS -X POST "http://127.0.0.1:18081/v1alpha/envs/${ENV_ID:-topo2-sandbox}/mcp" \
  -H "Content-Type: application/json" \
  -H "Accept: application/json, text/event-stream" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'

# 4. Export TOPO2_API_KEY (set to AI_GATEWAY_API_KEY when using Kong or LiteLLM)
#    and launch Codex CLI or OpenCode from local-harness/
export TOPO2_API_KEY="${AI_GATEWAY_API_KEY:-topo2-local-dev}"
export CODEX_HOME="/tmp/codex-topo2"
mkdir -p "${CODEX_HOME}"
cp codex-config.toml "${CODEX_HOME}/config.toml"
codex
# or:
opencode
```

> **Note:** OpenAI Codex CLI reads `config.toml` from `CODEX_HOME` (its `-c` flag accepts individual `key=value` overrides rather than a whole TOML file). Run `command -v codex && codex --version` before launching to confirm `codex` points to the OpenAI Codex CLI rather than an unrelated `/usr/bin/codex` binary.
