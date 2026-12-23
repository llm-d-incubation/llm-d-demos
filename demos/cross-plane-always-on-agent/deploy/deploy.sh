#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Idempotent Kubernetes deployment script for the Cross-Plane Always-On Agent
# delta overlay (Part 2):
#   - single-container xplane CPO in Phase 2 Topology 1 mode (deploy/02-cpo.yaml)
#     using direct ateapi-grpc, Frame-1 streaming wake, and unconditional suspend
#     directly in front of upstream agent-substrate-epp
#   - optional router-predictor-proxy (deploy/01-router-predictor.yaml) enabled
#     only when --with-router-predictor or ENABLE_ROUTER_PREDICTOR=1 is set
#
# Reuses Part 1 (`../always-on-sandboxed-agent/`) for base manifests and
# symmetric frontends (`adk-web`, `kagent`, `librechat`; no default).
#
# Supports `--base-dir <path>`, `--frontend adk-web|kagent|librechat`,
# `--controller substrate|ax`, `--ai-gateway none|kong|litellm`,
# `--ai-gateway-namespace <ns>`, `--deploy-ai-gateway`, `--with-base`,
# `--overlay-only`, `--with-router-predictor`, `--dry-run`, and `--teardown`.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${DEMO_DIR}/../.." && pwd)"

# shellcheck source=../../shared/deploy/lib.sh
source "${REPO_ROOT}/shared/deploy/lib.sh"

BASE_DIR="${BASE_DIR:-${DEMO_DIR}/../always-on-sandboxed-agent}"
BASE_DIR_EXPLICIT=0
FRONTEND="${FRONTEND:-}"
CONTROLLER="${CONTROLLER:-substrate}"
AI_GATEWAY="${AI_GATEWAY:-none}"
AI_GATEWAY_NAMESPACE="${AI_GATEWAY_NAMESPACE:-ai-gateway}"
DEPLOY_AI_GATEWAY="${DEPLOY_AI_GATEWAY:-false}"
AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY:-}"
WITH_BASE=0
OVERLAY_ONLY=0
ENABLE_ROUTER_PREDICTOR="${ENABLE_ROUTER_PREDICTOR:-0}"
MODE="apply"

NAMESPACE="${NAMESPACE:-llm-d-agent-substrate}"
LLMD_NAMESPACE="${LLMD_NAMESPACE:-llm-d-agent-substrate}"
# Default upstream atespace and template (templates installed in agent-hermes-interactive:
# hermes/opencode for substrate, hermes-ax/opencode-ax for ax).
# Override INTERACTIVE_ATESPACE / ACTOR_TEMPLATE for another harness or custom template.
INTERACTIVE_ATESPACE="${INTERACTIVE_ATESPACE:-agent-hermes-interactive}"
USER_ACTOR_TEMPLATE="$(trim_ws "${ACTOR_TEMPLATE:-}")"
USER_AX_GATEWAY_NAME="$(trim_ws "${AX_GATEWAY_NAME:-}")"
USER_UPSTREAM_LLMD_URL="$(trim_ws "${UPSTREAM_LLMD_URL:-}")"
MODEL_NAME="${MODEL_NAME:-Qwen/Qwen3-32B}"
GUIDE_NAME="${GUIDE_NAME:-agent-substrate}"

IMAGE_TAG="${IMAGE_TAG:-latest}"

# Default Phase 2 architecture: single-container xplane talks directly to upstream
# guides/agent-substrate/router (agent-substrate-epp:80) or the optional AI Model
# Gateway (kong-gateway-proxy:80 / litellm:4000) and Agent Substrate gRPC
# (api.ate-system.svc:443) with zero sidecars and zero predictor proxy.
CPO_ACTOR_BACKEND="${CPO_ACTOR_BACKEND:-ateapi-grpc}"
ATE_GRPC_ENDPOINT="${ATE_GRPC_ENDPOINT:-api.ate-system.svc:443}"
ATENET_ADDR="${ATENET_ADDR:-atenet-router.ate-system.svc:443}"
WAKE_URL_TEMPLATE="${WAKE_URL_TEMPLATE:-}"
TRACELAB_DATASET_FILE="${TRACELAB_DATASET_FILE:-${DEMO_DIR}/data/replay_sessions.jsonl}"

usage() {
  cat <<'EOF'
Usage: deploy.sh [options]

Deploy or preview the Part 2 cross-plane overlay (single-container xplane CPO)
layered on top of Part 1 (../always-on-sandboxed-agent/).

Options:
  --base-dir <path>                 Path to Part 1 demo (default: ../always-on-sandboxed-agent)
  --frontend <adk-web|kagent|librechat>
                                    Frontend passed to Part 1 base (required when Part 1 is
                                    invoked via --with-base or apply without --overlay-only)
  --controller <substrate|ax>       Session router controller (default: substrate). In ax mode,
                                    forwards --controller ax and wires AX_GATEWAY_NAME=cpo-egress
                                    on session-router.
  --ai-gateway <none|kong|litellm>  Optional AI Model Gateway in front of llm-d (default: none).
                                    Routes xplane CPO (or optional router-predictor-proxy) upstream
                                    through Kong (:80) or LiteLLM (:4000) while actors stay pinned
                                    to cpo:8085.
  --ai-gateway-namespace <ns>       Namespace for the AI Model Gateway (default: ai-gateway)
  --deploy-ai-gateway               Also deploy (or tear down) the selected Kong or LiteLLM gateway
  --with-base                       Include Part 1 base manifests in --dry-run or --teardown
  --overlay-only                    In apply mode, skip Part 1 deploy (requires Part 1 running)
  --with-router-predictor           Also deploy optional router-predictor-proxy (01-router-predictor.yaml)
                                    and enable SessionControlAPI KV offload/prewarm hints
  --dry-run                         Render Kubernetes manifests to stdout without cluster access
  --teardown                        Delete Part 2 cross-plane resources from NAMESPACE
  -h, --help                        Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run)
      MODE="dry-run"
      shift
      ;;
    --teardown)
      MODE="teardown"
      shift
      ;;
    --with-base)
      WITH_BASE=1
      shift
      ;;
    --overlay-only)
      OVERLAY_ONLY=1
      shift
      ;;
    --with-router-predictor)
      ENABLE_ROUTER_PREDICTOR=1
      shift
      ;;
    --base-dir)
      if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
        echo "ERROR: --base-dir requires a non-empty path" >&2
        exit 1
      fi
      BASE_DIR="$2"
      BASE_DIR_EXPLICIT=1
      shift 2
      ;;
    --frontend)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --frontend requires a value (adk-web|kagent|librechat)" >&2
        usage >&2
        exit 1
      fi
      FRONTEND="$2"
      shift 2
      ;;
    --controller)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --controller requires a value (substrate|ax)" >&2
        usage >&2
        exit 1
      fi
      CONTROLLER="$2"
      shift 2
      ;;
    --ai-gateway)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --ai-gateway requires a value (none|kong|litellm)" >&2
        usage >&2
        exit 1
      fi
      AI_GATEWAY="$2"
      shift 2
      ;;
    --ai-gateway-namespace)
      if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
        echo "ERROR: --ai-gateway-namespace requires a non-empty namespace" >&2
        usage >&2
        exit 1
      fi
      AI_GATEWAY_NAMESPACE="$2"
      shift 2
      ;;
    --deploy-ai-gateway)
      DEPLOY_AI_GATEWAY="true"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument '$1' (run with --help for usage)" >&2
      exit 1
      ;;
  esac
done

if (( WITH_BASE == 1 && OVERLAY_ONLY == 1 )); then
  echo "ERROR: --with-base and --overlay-only are mutually exclusive" >&2
  exit 1
fi

if (( WITH_BASE == 1 )) || [[ "${MODE}" == "apply" && "${OVERLAY_ONLY}" -eq 0 ]]; then
  require_frontend "${FRONTEND}" usage
elif [[ -n "$(trim_ws "${FRONTEND}")" ]]; then
  require_frontend "${FRONTEND}" usage
fi

validate_ai_gateway "${AI_GATEWAY}" usage
AI_GATEWAY_NAMESPACE="$(trim_ws "${AI_GATEWAY_NAMESPACE}")"
if [[ -z "${AI_GATEWAY_NAMESPACE}" ]]; then
  echo "ERROR: AI_GATEWAY_NAMESPACE must not be empty" >&2
  usage >&2
  exit 1
fi

DEPLOY_AI_GATEWAY="$(trim_ws "${DEPLOY_AI_GATEWAY}")"
case "${DEPLOY_AI_GATEWAY}" in
  true|false)
    ;;
  *)
    echo "ERROR: DEPLOY_AI_GATEWAY must be 'true' or 'false' (got '${DEPLOY_AI_GATEWAY}')" >&2
    usage >&2
    exit 1
    ;;
esac

if [[ "${DEPLOY_AI_GATEWAY}" == "true" && "${AI_GATEWAY}" == "none" ]]; then
  echo "ERROR: --deploy-ai-gateway requires --ai-gateway kong|litellm (got 'none')" >&2
  usage >&2
  exit 1
fi

AI_GATEWAY_UPSTREAM_V1="$(ai_gateway_upstream_url "${AI_GATEWAY}" "${AI_GATEWAY_NAMESPACE}" "${LLMD_NAMESPACE}")"
if [[ -n "${USER_UPSTREAM_LLMD_URL}" ]]; then
  UPSTREAM_LLMD_URL="${USER_UPSTREAM_LLMD_URL}"
else
  # xplane (--infer-url) and router-predictor-proxy (UPSTREAM_URL) append the
  # incoming request URI (/v1/chat/completions, /v1/models), so strip trailing /v1.
  UPSTREAM_LLMD_URL="${AI_GATEWAY_UPSTREAM_V1%/v1}"
fi

CONTROLLER="$(trim_ws "${CONTROLLER}")"
case "${CONTROLLER}" in
  substrate)
    ACTOR_TEMPLATE="${USER_ACTOR_TEMPLATE:-hermes}"
    AX_GATEWAY_NAME="${USER_AX_GATEWAY_NAME}"
    ;;
  ax)
    ACTOR_TEMPLATE="${USER_ACTOR_TEMPLATE:-hermes-ax}"
    AX_GATEWAY_NAME="${USER_AX_GATEWAY_NAME:-cpo-egress}"
    ;;
  *)
    echo "ERROR: unsupported CONTROLLER '${CONTROLLER}' (supported: substrate, ax)" >&2
    usage >&2
    exit 1
    ;;
esac

CPO_ACTOR_MODEL_BASE_URL="http://cpo.${NAMESPACE}.svc.cluster.local:8085/v1"

invoke_base_deploy() {
  # Keep Part 1 actors pinned to xplane CPO (cpo:8085/v1) and AX_GATEWAY_NAME=cpo-egress
  # while forwarding AI_GATEWAY so Part 1 session-router injects OPENAI_API_KEY /
  # AI_GATEWAY_API_KEY into AX tasks. DEPLOY_AI_GATEWAY=false prevents duplicate
  # gateway deployment/teardown because Part 2 owns the AI gateway lifecycle.
  if [[ "${CONTROLLER}" == "ax" ]]; then
    AI_GATEWAY="${AI_GATEWAY}" AI_GATEWAY_NAMESPACE="${AI_GATEWAY_NAMESPACE}" \
      DEPLOY_AI_GATEWAY="false" AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY}" \
      MODEL_BASE_URL="${CPO_ACTOR_MODEL_BASE_URL}" \
      AX_GATEWAY_NAME="${AX_GATEWAY_NAME}" ACTOR_TEMPLATE="${ACTOR_TEMPLATE}" \
      "${BASE_DIR}/deploy/deploy.sh" --frontend "${FRONTEND}" --controller "${CONTROLLER}" "$@"
  else
    AI_GATEWAY="${AI_GATEWAY}" AI_GATEWAY_NAMESPACE="${AI_GATEWAY_NAMESPACE}" \
      DEPLOY_AI_GATEWAY="false" AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY}" \
      MODEL_BASE_URL="${CPO_ACTOR_MODEL_BASE_URL}" \
      ACTOR_TEMPLATE="${ACTOR_TEMPLATE}" \
      "${BASE_DIR}/deploy/deploy.sh" --frontend "${FRONTEND}" --controller "${CONTROLLER}" "$@"
  fi
}

require_base_deploy() {
  if [[ ! -x "${BASE_DIR}/deploy/deploy.sh" ]]; then
    echo "ERROR: Part 1 base deploy script not found at '${BASE_DIR}/deploy/deploy.sh'." >&2
    echo "       Ensure demos/always-on-sandboxed-agent/ is checked out, pass --base-dir <path>," >&2
    echo "       or deploy Part 1 first and pass --overlay-only." >&2
    exit 1
  fi
}

if (( BASE_DIR_EXPLICIT == 1 || WITH_BASE == 1 )); then
  require_base_deploy
fi

normalize_image_registry

ROUTER_PREDICTOR_IMAGE="${ROUTER_PREDICTOR_IMAGE:-${IMAGE_REGISTRY}/router-predictor-proxy:${IMAGE_TAG}}"
XPLANE_IMAGE="${XPLANE_IMAGE:-${CPO_IMAGE:-${IMAGE_REGISTRY}/xplane:v0.2.0}}"

if (( ENABLE_ROUTER_PREDICTOR == 1 )); then
  CPO_INFER_URL="${CPO_INFER_URL:-http://router-predictor-proxy:8086}"
  SESSION_CONTROL_URL="${SESSION_CONTROL_URL:-http://router-predictor-proxy:8086}"
  CPO_KV_OFFLOAD_ENABLED="${CPO_KV_OFFLOAD_ENABLED:-true}"
  MANIFESTS=(
    "${SCRIPT_DIR}/01-router-predictor.yaml"
    "${SCRIPT_DIR}/02-cpo.yaml"
  )
else
  CPO_INFER_URL="${CPO_INFER_URL:-${UPSTREAM_LLMD_URL}}"
  SESSION_CONTROL_URL="${SESSION_CONTROL_URL:-${UPSTREAM_LLMD_URL}}"
  CPO_KV_OFFLOAD_ENABLED="${CPO_KV_OFFLOAD_ENABLED:-false}"
  MANIFESTS=(
    "${SCRIPT_DIR}/02-cpo.yaml"
  )
fi

export NAMESPACE LLMD_NAMESPACE INTERACTIVE_ATESPACE ACTOR_TEMPLATE MODEL_NAME GUIDE_NAME
export CONTROLLER AX_GATEWAY_NAME AI_GATEWAY AI_GATEWAY_NAMESPACE
export IMAGE_REGISTRY IMAGE_REPO IMAGE_TAG
export ROUTER_PREDICTOR_IMAGE XPLANE_IMAGE
export UPSTREAM_LLMD_URL CPO_INFER_URL SESSION_CONTROL_URL CPO_KV_OFFLOAD_ENABLED WAKE_URL_TEMPLATE
export CPO_ACTOR_BACKEND ATE_GRPC_ENDPOINT ATENET_ADDR

VARS='${AI_GATEWAY} ${ROUTER_PREDICTOR_IMAGE} ${XPLANE_IMAGE} ${UPSTREAM_LLMD_URL} ${CPO_INFER_URL} ${SESSION_CONTROL_URL} ${CPO_KV_OFFLOAD_ENABLED} ${WAKE_URL_TEMPLATE} ${CPO_ACTOR_BACKEND} ${ATE_GRPC_ENDPOINT} ${INTERACTIVE_ATESPACE}'

if [[ "${MODE}" == "dry-run" ]]; then
  if [[ "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
    deploy_ai_gateway \
      --gateway "${AI_GATEWAY}" \
      --namespace "${AI_GATEWAY_NAMESPACE}" \
      --llmd-namespace "${LLMD_NAMESPACE}" \
      --model "${MODEL_NAME}" \
      --api-key "${AI_GATEWAY_API_KEY}" \
      --dry-run
    echo "---"
  fi
  if (( WITH_BASE == 1 )); then
    invoke_base_deploy --dry-run
  fi
  for manifest in "${MANIFESTS[@]}"; do
    echo "---"
    render_template "${manifest}" "${VARS}"
  done
  exit 0
fi

require_cmd kubectl

if [[ "${MODE}" == "teardown" ]]; then
  echo "==> Removing Part 2 cross-plane workloads from namespace ${NAMESPACE}..."
  for manifest in "${SCRIPT_DIR}/02-cpo.yaml" "${SCRIPT_DIR}/01-router-predictor.yaml"; do
    render_template "${manifest}" "${VARS}" | kubectl -n "${NAMESPACE}" delete --ignore-not-found=true -f -
  done
  kubectl -n "${NAMESPACE}" delete configmap tracelab-replay-dataset --ignore-not-found=true
  if (( WITH_BASE == 1 )); then
    echo "==> Removing Part 1 base workloads from ${BASE_DIR} (controller=${CONTROLLER})..."
    invoke_base_deploy --teardown
  fi
  if [[ "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
    teardown_ai_gateway \
      --gateway "${AI_GATEWAY}" \
      --namespace "${AI_GATEWAY_NAMESPACE}" \
      --llmd-namespace "${LLMD_NAMESPACE}" \
      --model "${MODEL_NAME}"
  fi
  exit 0
fi

if ! kubectl get namespace "${NAMESPACE}" >/dev/null 2>&1; then
  echo "ERROR: cannot access namespace '${NAMESPACE}'. Create it or verify cluster auth first." >&2
  exit 1
fi

if [[ "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
  require_cmd helm
  deploy_ai_gateway \
    --gateway "${AI_GATEWAY}" \
    --namespace "${AI_GATEWAY_NAMESPACE}" \
    --llmd-namespace "${LLMD_NAMESPACE}" \
    --model "${MODEL_NAME}" \
    --api-key "${AI_GATEWAY_API_KEY}"
fi

if [[ "${AI_GATEWAY}" != "none" && -n "$(trim_ws "${AI_GATEWAY_API_KEY}")" ]]; then
  echo "==> Syncing Secret/ai-gateway-api-key in namespace ${NAMESPACE}..."
  kubectl -n "${NAMESPACE}" create secret generic ai-gateway-api-key \
    --from-literal=AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY}" \
    --dry-run=client -o yaml | kubectl apply -f -
fi

if (( OVERLAY_ONLY == 1 )); then
  if ! kubectl -n "${NAMESPACE}" get svc session-router >/dev/null 2>&1; then
    echo "ERROR: Part 1 prerequisite svc/session-router not found in namespace '${NAMESPACE}'." >&2
    echo "       Deploy Part 1 (${BASE_DIR}) first, or omit --overlay-only." >&2
    exit 1
  fi
  if [[ "${CONTROLLER}" == "ax" ]]; then
    echo "==> Wiring AX_GATEWAY_NAME=${AX_GATEWAY_NAME}, AI_GATEWAY=${AI_GATEWAY}, MODEL_BASE_URL=${CPO_ACTOR_MODEL_BASE_URL} on deployment/session-router in ${NAMESPACE}..."
    kubectl -n "${NAMESPACE}" set env deployment/session-router \
      "AX_GATEWAY_NAME=${AX_GATEWAY_NAME}" \
      "AI_GATEWAY=${AI_GATEWAY}" \
      "MODEL_BASE_URL=${CPO_ACTOR_MODEL_BASE_URL}"
    kubectl -n "${NAMESPACE}" rollout status deployment/session-router --timeout=180s
  fi
else
  require_base_deploy
  echo "==> Deploying Part 1 base stack from ${BASE_DIR} (frontend=${FRONTEND}, controller=${CONTROLLER}, ai-gateway=${AI_GATEWAY})..."
  invoke_base_deploy
fi

if (( ENABLE_ROUTER_PREDICTOR == 1 )); then
  sync_tracelab_configmap "${NAMESPACE}" "${TRACELAB_DATASET_FILE}" kubectl
fi

for manifest in "${MANIFESTS[@]}"; do
  echo "==> Applying $(basename "${manifest}")"
  render_template "${manifest}" "${VARS}" | kubectl -n "${NAMESPACE}" apply -f -
done

echo "==> Waiting for Part 2 cross-plane rollouts in ${NAMESPACE}..."
if (( ENABLE_ROUTER_PREDICTOR == 1 )); then
  kubectl -n "${NAMESPACE}" rollout status deployment/router-predictor-proxy --timeout=120s
fi
kubectl -n "${NAMESPACE}" rollout status deployment/cpo --timeout=120s

echo "==> Cross-plane overlay deployed in ${NAMESPACE} (controller=${CONTROLLER}, ai-gateway=${AI_GATEWAY}):"
echo "    xplane CPO:            svc/cpo:8085 (data), svc/cpo:9090 (admin)"
echo "    Upstream inference:    ${CPO_INFER_URL}"
if (( ENABLE_ROUTER_PREDICTOR == 1 )); then
  echo "    router-predictor-proxy: svc/router-predictor-proxy:8086 -> ${UPSTREAM_LLMD_URL}"
fi
if [[ "${AI_GATEWAY}" != "none" ]]; then
  echo "    AI Model Gateway:      ${AI_GATEWAY} (${UPSTREAM_LLMD_URL})"
  echo "    Auth passthrough:      actor OPENAI_API_KEY / AI_GATEWAY_API_KEY -> cpo:8085 -> ${AI_GATEWAY}"
fi
echo "    Grafana dashboard:     deploy/observability/grafana-cross-plane-dashboard.json"
if [[ "${CONTROLLER}" == "ax" ]]; then
  echo "    AX Gateway binding:    session-router AX_GATEWAY_NAME=${AX_GATEWAY_NAME}"
  echo "    AX templates:          deploy/ax/gateway-cpo-egress.yaml.tmpl & deploy/ax/actor-template-cpo-ax.yaml.tmpl"
fi
