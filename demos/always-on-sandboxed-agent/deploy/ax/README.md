<!-- SPDX-License-Identifier: Apache-2.0 -->
# AX (Agent Executor) Mode Reference

This guide is the AX-specific setup reference for `CONTROLLER=ax` in `demos/always-on-sandboxed-agent/`. It assumes the shared prerequisites from the [demo README](../../README.md#1-shared-setup) (`llm-d` `Qwen/Qwen3-32B` + `agent-substrate-epp`, Agent Substrate `v1.0.1`, `IMAGE_REGISTRY`, `session-router` image, and `hermes-api-key` Secret) are already in place.

AX mode is harness-agnostic: it works symmetrically with **Hermes** (`hermes-ax`), **OpenCode** (`opencode-ax`), or any custom OpenAI-compatible harness image (via `AX_TASK_COMMANDS`). Tested with AX `v0.4.0` on Agent Substrate `v1.0.1`.

## AX Prerequisites & Images

1. **Tools:** `kubectl`, `envsubst` (`gettext`), `docker`, `openssl`, `curl`, `jq` (optional if running the smoke test with `python3`), and `kubectl-ate` `v1.0.1` (`v1.0.1` `kubectl-ate` and `ateworker-gvisor:v1.0.1` are verified compatible against `v1.0.0` `ate-api-server`/`ate-controller` clusters). Direct `kubectl-ate` install with SHA-256 verification:

   ```bash
   curl -fsSLO https://github.com/agent-substrate/substrate/releases/download/v1.0.1/kubectl-ate-linux-amd64
   curl -fsSLO https://github.com/agent-substrate/substrate/releases/download/v1.0.1/kubectl-ate-linux-amd64.sha256
   sha256sum -c kubectl-ate-linux-amd64.sha256
   install -m 0755 kubectl-ate-linux-amd64 "$HOME/.local/bin/kubectl-ate"
   ```

2. **Install AX `v0.4.0`** (CLI + cluster control plane in namespace `ax-system`, requires cluster admin on GKE or a local `kind` cluster):

   ```bash
   curl -fsSL https://github.com/google/ax/releases/download/v0.4.0/install.sh | AX_VERSION=v0.4.0 sh
   export PATH="$HOME/.ax/bin:$PATH"
   ax version                                      # ax version v0.4.0 (API v1alpha1)
   ax install                                      # ends with: ==> AX is ready in namespace "ax-system".
   ```

   If `curl | sh` is disallowed, download and verify the release tarball directly (`ax_linux_amd64.tar.gz` or matching OS/arch):

   ```bash
   curl -fsSLO https://github.com/google/ax/releases/download/v0.4.0/ax_linux_amd64.tar.gz
   curl -fsSLO https://github.com/google/ax/releases/download/v0.4.0/checksums.txt
   grep "ax_linux_amd64.tar.gz" checksums.txt | sha256sum -c -
   mkdir -p "$HOME/.ax/bin" && tar -xzf ax_linux_amd64.tar.gz -C "$HOME/.ax/bin" ax
   ```

   If `ax` fails on GKE with `tunnel started on port ... but health check failed`, port-forward `svc/ax-server` manually and pass `--server 127.0.0.1:18080`:

   ```bash
   kubectl -n ax-system port-forward svc/ax-server 18080:8080 >/tmp/ax-pf.log 2>&1 &
   ax --server 127.0.0.1:18080 get gateways -A
   ```

3. **SPIFFE allowlist on `atenet-router`:** Allow both `ax-server` and `session-router` (`ate-setup --ingress-allowed-spiffe-ids` replaces the whole list, so pass both at once):

   ```bash
   --ingress-allowed-spiffe-ids "spiffe://cluster.local/ns/ax-system/sa/ax-server,spiffe://cluster.local/ns/${NAMESPACE:-llm-d-agent-substrate}/sa/session-router"
   ```

4. **AX variables & `AX_RUNNER_VOLUME_IMAGE`:**

   ```bash
   export NAMESPACE="${NAMESPACE:-llm-d-agent-substrate}"
   export INTERACTIVE_ATESPACE="${INTERACTIVE_ATESPACE:-agent-hermes-interactive}"
   export AI_GATEWAY="${AI_GATEWAY:-none}"                  # none | kong | litellm
   export AI_GATEWAY_NAMESPACE="${AI_GATEWAY_NAMESPACE:-ai-gateway}"
   source ../../shared/deploy/lib.sh
   export LLMD_HOST="agent-substrate-epp.${NAMESPACE}.svc.cluster.local"
   export AI_GATEWAY_HOST="$(ai_gateway_host "${AI_GATEWAY}" "${AI_GATEWAY_NAMESPACE}" "${NAMESPACE}")"
   export AI_GATEWAY_PORT="$(ai_gateway_port "${AI_GATEWAY}")"
   export MODEL_BASE_URL="$(ai_gateway_upstream_url "${AI_GATEWAY}" "${AI_GATEWAY_NAMESPACE}" "${NAMESPACE}")"
   export AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY:-none}"  # set gateway key when AI_GATEWAY=kong|litellm
   export MODEL_NAME="${MODEL_NAME:-Qwen/Qwen3-32B}"
   export AX_SERVER_URL="${AX_SERVER_URL:-ax-server.ax-system.svc.cluster.local:8080}"
   export WORKER_REPLICAS="${WORKER_REPLICAS:-4}"
   export SANDBOX_POOL="${SANDBOX_POOL:-hermes}"
   export SUBSTRATE_WORKER_IMAGE="${SUBSTRATE_WORKER_IMAGE:-ghcr.io/agent-substrate/substrate/ateworker-gvisor:v1.0.1}"
   export LLMD_SRC="${LLMD_SRC:-$HOME/llm-d}"

   curl -fsSL https://github.com/google/ax/releases/download/v0.4.0/images.env -o /tmp/ax-images.env
   . /tmp/ax-images.env && export AX_RUNNER_VOLUME_IMAGE="${AX_RUNNER_VOLUME_REF}"
   ```

5. **Harness image (`ACTOR_IMAGE`):** Because `ax-runner` drops privileges to UID `1000`, every file in the harness image must be world-readable (`chmod -R a+rX`). For Hermes (from [`guides/agent-substrate/hermes/actor`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/hermes/actor)):

   ```bash
   [ -d "${LLMD_SRC}" ] || git clone https://github.com/llm-d/llm-d.git "${LLMD_SRC}"
   HARNESS_SRC="$(mktemp -d)"
   cp -r "${LLMD_SRC}/guides/agent-substrate/hermes/actor/." "${HARNESS_SRC}" && chmod -R a+rX "${HARNESS_SRC}"
   docker build --platform linux/amd64 -t "${IMAGE_REGISTRY}/hermes:ax-hermes" "${HARNESS_SRC}"
   docker push "${IMAGE_REGISTRY}/hermes:ax-hermes"
   export ACTOR_IMAGE="$(docker inspect --format='{{range .RepoDigests}}{{println .}}{{end}}' "${IMAGE_REGISTRY}/hermes:ax-hermes" | grep -m1 "^${IMAGE_REGISTRY}/hermes@")"
   ```

   For OpenCode (`opencode-ax`), `llm-d/llm-d` `main` does not yet include an OpenCode actor directory: build from [`llm-d/llm-d#3162`](https://github.com/llm-d/llm-d/pull/3162) (`guides/agent-substrate/actors/opencode`, which provides `Dockerfile`, `adapter.py`, and `opencode.json.tmpl`) or use a plain `opencode` image (`ax_controller.py` falls back to `opencode serve` when `/opt/opencode/adapter.py` is absent).

## Create AX WorkerPool, ActorTemplate, and Gateway

Run these commands from `demos/always-on-sandboxed-agent` (set `HARNESS_WORKLOAD=hermes ACTOR_TEMPLATE=hermes-ax` for Hermes, or `HARNESS_WORKLOAD=opencode ACTOR_TEMPLATE=opencode-ax` for OpenCode):

1. **WorkerPool** ([`workerpool-ax.yaml.tmpl`](workerpool-ax.yaml.tmpl), sized `2.5` CPU / `3 GiB` for a `2` CPU / `2 GiB` AX actor). On single-pool GKE clusters without dedicated `pool=${SANDBOX_POOL}` nodes, replace `nodeSelector` (`cloud.google.com/gke-nodepool: <pool-name>`) and remove the `ate.dev/sandboxClass` toleration before applying:

   ```bash
   export HARNESS_WORKLOAD="${HARNESS_WORKLOAD:-hermes}"
   export ACTOR_TEMPLATE="${ACTOR_TEMPLATE:-hermes-ax}"
   kubectl ate create atespace "${INTERACTIVE_ATESPACE}" || true
   envsubst < deploy/ax/workerpool-ax.yaml.tmpl | kubectl apply -f -
   kubectl ate get workers                         # wait for WORKER_STATE_ACTIVE
   ```

2. **ActorTemplate** ([`actor-template-ax.yaml.tmpl`](actor-template-ax.yaml.tmpl), created after workers are active so the golden snapshot succeeds):

   ```bash
   export ACTOR_API_KEY="$(kubectl -n "${NAMESPACE}" get secret hermes-api-key -o jsonpath='{.data.HERMES_API_KEY}' | base64 -d)"
   envsubst < deploy/ax/actor-template-ax.yaml.tmpl | kubectl ate create actor-template -f -
   kubectl ate get actor-templates -a "${INTERACTIVE_ATESPACE}"    # wait for GOLDEN TAG (~20 s)
   ```

3. **AX Gateway** ([`gateway.yaml.tmpl`](gateway.yaml.tmpl) for direct `llm-d` on port `80`, or [`gateway-ai-gateway-egress.yaml.tmpl`](gateway-ai-gateway-egress.yaml.tmpl) when `AI_GATEWAY=kong|litellm` for Kong `:80` or LiteLLM `:4000`; AX `v0.4.0` uses `apply`, while builds after `google/ax#874` use `create`):

   ```bash
   # Direct llm-d (AI_GATEWAY=none):
   envsubst < deploy/ax/gateway.yaml.tmpl | ax apply -f -
   # Optional AI Model Gateway (AI_GATEWAY=kong or litellm):
   # envsubst < deploy/ax/gateway-ai-gateway-egress.yaml.tmpl | ax apply -f -
   ```

4. **Deploy `session-router` + selected frontend:**

   ```bash
   make deploy FRONTEND="${FRONTEND}" CONTROLLER=ax AI_GATEWAY="${AI_GATEWAY}"
   make port-forward FRONTEND="${FRONTEND}"        # opens on http://localhost:8080 (override with LOCAL_PORT=8081)
   ```

   *(If local port `8080` is occupied, set `LOCAL_PORT=8081` on `make port-forward`, and also on `make deploy` when `FRONTEND=librechat` so `DOMAIN_CLIENT` and `DOMAIN_SERVER` match.)*

## Smoke Test: Two Turns Across an Idle Suspend

Turn 1 creates an AX `Task` (`ax apply` + `ax resume task`) and writes `/workspace/hello.py`. After 60 s of inactivity, `IdleSuspender` runs `ax suspend task`. Turn 2 wakes the sandbox through `atenet-router` and runs the file, verifying `/workspace` and memory survive suspend:

```bash
kubectl -n "${NAMESPACE}" port-forward svc/session-router 8090:8090 >/dev/null & PF_PID=$!
sleep 2
curl -s http://127.0.0.1:8090/ | jq -r .controller
SESSION="smoke-$(date +%s)"
turn() {
  curl -sS http://127.0.0.1:8090/v1/chat/completions -H "Content-Type: application/json" -H "X-Session-Id: ${SESSION}" \
    -d "$(jq -n --arg m "${ACTOR_TEMPLATE}" --arg c "$1" '{model: $m, messages: [{role: "user", content: $c}]}')" | jq -r '.choices[0].message.content'
}
turn "Create /workspace/hello.py that prints 'Hello from Always-On Sandboxed Agent!', then read it back."
sleep 90
ax get tasks -a "${INTERACTIVE_ATESPACE}"
turn "Run python3 /workspace/hello.py and show me its output."
```

Expected output (wording varies per model run; turn 1 takes longer while the Task initializes):

```text
ax
<reply showing the contents of /workspace/hello.py>
<Task agent-<32 hex characters> in state Suspended>
<reply containing: Hello from Always-On Sandboxed Agent!>
```

## Cleanup (AX Components)

```bash
kill "${PF_PID}" 2>/dev/null || true
make teardown FRONTEND="${FRONTEND}" CONTROLLER=ax
# Delete active AX Tasks listed by: ax get tasks -a "${INTERACTIVE_ATESPACE}"
ax delete task <task-name> -a "${INTERACTIVE_ATESPACE}"
ax delete gateway llmd-egress -a "${INTERACTIVE_ATESPACE}"
kubectl ate delete actor-template "${ACTOR_TEMPLATE}" -a "${INTERACTIVE_ATESPACE}"
kubectl -n "${INTERACTIVE_ATESPACE}" delete workerpool "${HARNESS_WORKLOAD}-workerpool" --ignore-not-found=true
```

## Security

`session-router` and `ax-server` `v0.4.0` have no built-in authentication. Keep both services cluster-internal (do not expose them via `LoadBalancer`, `Ingress`, or external `Gateway`), and restrict who can `port-forward` to them.

## Environment Variables (`CONTROLLER=ax`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `CONTROLLER` | `substrate` | Set to `ax` to manage sandbox lifecycle with the `ax` CLI |
| `AX_SERVER_URL` | `""` | `ax-server` gRPC address passed via `--server` |
| `AX_GATEWAY_NAME` | `llmd-egress` (`ai-gateway-egress` when `AI_GATEWAY=kong\|litellm`) | `ax.io/v1alpha1` `Gateway` bound to every created Task |
| `AI_GATEWAY` | `none` | Optional AI Model Gateway (`none`, `kong`, or `litellm`) |
| `MODEL_BASE_URL` | resolved from `AI_GATEWAY` | OpenAI `/v1` base URL injected into AX Tasks when `AI_GATEWAY != none` |
| `AI_GATEWAY_KEY_FILE` | `/var/run/secrets/ai-gateway/AI_GATEWAY_API_KEY` | Optional secret file mounted from `Secret/ai-gateway-api-key` for `OPENAI_API_KEY` / `AI_GATEWAY_API_KEY` injection |
| `AX_BIN` | `ax` | Path or binary name for the `ax` CLI |
| `AX_APPLY_CMD` | `apply` | Task submit verb (`apply` for AX `v0.4.0`; `create` for builds after `google/ax#874`) |
| `AX_TASK_COMMANDS` | `""` | Optional JSON string array overriding `spec.commands` for custom harnesses |
| `AX_COMMAND_TIMEOUT_SECONDS` | `120` | Subprocess timeout for `ax` CLI invocations |
| `HERMES_TOOLSETS` | `terminal,file` | Comma-separated Hermes API server toolsets injected at startup |
| `ACTOR_PORT` | `80` | Target HTTP port inside the actor (`!= 80` enables HTTP `CONNECT` forwarding) |
| `ROUTER_CONNECT_URL` | derived `:8444` | `atenet-router` `CONNECT` proxy URL (e.g. `https://atenet-router.ate-system.svc:8444`) |
| `WAKE_RETRY_ATTEMPTS`, `WAKE_RETRY_DELAY_SECONDS` | `3`, `2` (`deploy.sh --controller ax`: `16`, `2`) | Retries on `503`/`504` (and `502` in AX mode) while a sandbox starts or wakes |
