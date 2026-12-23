#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Idempotent Kubernetes deployment script for Always-On Sandboxed Agent.
# Deploys the selected session-router controller (`CONTROLLER=substrate|ax`)
# plus the single selected frontend (`FRONTEND` env var or `--frontend`, no default):
#   - `adk-web`: Google ADK Web (`frontends/adk-web/adk-web.yaml`)
#   - `kagent`: CNCF kagent A2A BYO bridge (`frontends/kagent/`)
#   - `librechat`: LibreChat (MIT) + MongoDB (`frontends/librechat/librechat-config.yaml` + `shared/frontends/librechat/base.yaml`)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${DEMO_DIR}/../.." && pwd)"

# shellcheck source=../../shared/deploy/lib.sh
source "${REPO_ROOT}/shared/deploy/lib.sh"

usage() {
  cat <<'EOF'
Usage: deploy/deploy.sh --frontend <adk-web|kagent|librechat> [--controller <substrate|ax>] [--ai-gateway <none|kong|litellm>] [--ai-gateway-namespace <ns>] [--deploy-ai-gateway] [--dry-run | --teardown | --port-forward]

Deploys session-router (substrate or ax) plus the selected frontend (no default frontend),
optionally routing actor inference through Kong AI Gateway or LiteLLM Proxy.

Options:
  --frontend <name>               Required frontend: adk-web | kagent | librechat
  --controller <name>             Session router controller: substrate (default) | ax
  --ai-gateway <name>             Optional AI Model Gateway: none (default) | kong | litellm
  --ai-gateway-namespace <ns>     Namespace for the AI Model Gateway (default: ai-gateway)
  --deploy-ai-gateway             Also deploy (or tear down) the selected Kong or LiteLLM gateway
  --dry-run                       Render manifests to stdout without touching the cluster
  --teardown                      Delete deployed frontend and session-router resources
  --port-forward                  Forward the selected frontend service to LOCAL_PORT (default: 8080)
  -h, --help                      Show this help text

Set SKIP_ROUTER=true to deploy or remove only the frontend and leave session-router untouched.
EOF
}

NAMESPACE="${NAMESPACE:-llm-d-agent-substrate}"
ADK_NAMESPACE="${ADK_NAMESPACE:-${NAMESPACE}}"
KAGENT_NAMESPACE="${KAGENT_NAMESPACE:-kagent}"
KAGENT_VERSION="${KAGENT_VERSION:-0.10.7}"
FRONTEND="${FRONTEND:-}"
CONTROLLER="${CONTROLLER:-substrate}"
AI_GATEWAY="${AI_GATEWAY:-none}"
AI_GATEWAY_NAMESPACE="${AI_GATEWAY_NAMESPACE:-ai-gateway}"
DEPLOY_AI_GATEWAY="${DEPLOY_AI_GATEWAY:-false}"
AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY:-}"
SKIP_ROUTER="${SKIP_ROUTER:-false}"
LOCAL_PORT="${LOCAL_PORT:-8080}"

# Default upstream atespace and template (override INTERACTIVE_ATESPACE / ACTOR_TEMPLATE for another harness).
INTERACTIVE_ATESPACE="${INTERACTIVE_ATESPACE:-agent-hermes-interactive}"
USER_ACTOR_TEMPLATE="${ACTOR_TEMPLATE:-}"
USER_AX_GATEWAY_NAME="${AX_GATEWAY_NAME:-}"
USER_MODEL_BASE_URL="${MODEL_BASE_URL:-}"
MODEL_NAME="${MODEL_NAME:-Qwen/Qwen3-32B}"
GUIDE_NAME="${GUIDE_NAME:-agent-substrate}"
APP_PART_OF="always-on-sandboxed-agent"
LIBRECHAT_CONFIG_MAP="librechat-config"

IMAGE_TAG="${IMAGE_TAG:-latest}"
LIBRECHAT_IMAGE="${LIBRECHAT_IMAGE:-ghcr.io/danny-avila/librechat:latest}"
MONGODB_IMAGE="${MONGODB_IMAGE:-mongo:7}"
LIBRECHAT_DOMAIN_CLIENT="${LIBRECHAT_DOMAIN_CLIENT:-http://localhost:${LOCAL_PORT}}"
LIBRECHAT_DOMAIN_SERVER="${LIBRECHAT_DOMAIN_SERVER:-http://localhost:${LOCAL_PORT}}"

GATEWAY_ATE_API_ENDPOINT="${GATEWAY_ATE_API_ENDPOINT:-api.ate-system.svc:443}"
ATENET_ADDR="${ATENET_ADDR:-atenet-router.ate-system.svc:443}"
AX_SERVER_URL="${AX_SERVER_URL:-ax-server.ax-system.svc.cluster.local:8080}"
AX_APPLY_CMD="${AX_APPLY_CMD:-apply}"
HERMES_TOOLSETS="${HERMES_TOOLSETS:-terminal,file}"

MODE="apply"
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
    --port-forward)
      MODE="port-forward"
      shift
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
      echo "ERROR: unknown argument '$1'" >&2
      usage >&2
      exit 1
      ;;
  esac
done

require_frontend "${FRONTEND}" usage
validate_ai_gateway "${AI_GATEWAY}" usage

if [[ "${DEPLOY_AI_GATEWAY}" == "true" && "${AI_GATEWAY}" == "none" ]]; then
  echo "ERROR: --deploy-ai-gateway requires --ai-gateway kong|litellm (got 'none')" >&2
  usage >&2
  exit 1
fi

AI_GATEWAY_HOST="$(ai_gateway_host "${AI_GATEWAY}" "${AI_GATEWAY_NAMESPACE}" "${NAMESPACE}")"
AI_GATEWAY_PORT="$(ai_gateway_port "${AI_GATEWAY}")"
MODEL_BASE_URL="${USER_MODEL_BASE_URL:-$(ai_gateway_upstream_url "${AI_GATEWAY}" "${AI_GATEWAY_NAMESPACE}" "${NAMESPACE}")}"
if [[ -n "$(trim_ws "${USER_AX_GATEWAY_NAME}")" ]]; then
  AX_GATEWAY_NAME="$(trim_ws "${USER_AX_GATEWAY_NAME}")"
elif [[ "${AI_GATEWAY}" == "none" ]]; then
  AX_GATEWAY_NAME="llmd-egress"
else
  AX_GATEWAY_NAME="ai-gateway-egress"
fi

CONTROLLER="$(trim_ws "${CONTROLLER}")"
ROUTER_MANIFEST="${SCRIPT_DIR}/session-router.yaml"
case "${CONTROLLER}" in
  substrate)
    ACTOR_TEMPLATE="${USER_ACTOR_TEMPLATE:-hermes}"
    ACTOR_TEMPLATES="${ACTOR_TEMPLATES:-}"
    EGRESS_POLICY_PATH="${EGRESS_POLICY_PATH:-/etc/session-router/egress-policy.yaml}"
    ACTOR_PORT="${ACTOR_PORT:-80}"
    ROUTER_CONNECT_URL="${ROUTER_CONNECT_URL:-}"
    WAKE_RETRY_ATTEMPTS="${WAKE_RETRY_ATTEMPTS:-3}"
    WAKE_RETRY_DELAY_SECONDS="${WAKE_RETRY_DELAY_SECONDS:-2}"
    ;;
  ax)
    ACTOR_TEMPLATE="${USER_ACTOR_TEMPLATE:-hermes-ax}"
    ACTOR_TEMPLATES="${ACTOR_TEMPLATES:-hermes-ax,opencode-ax}"
    EGRESS_POLICY_PATH=""
    ACTOR_PORT="${ACTOR_PORT:-8080}"
    ROUTER_CONNECT_URL="${ROUTER_CONNECT_URL:-https://atenet-router.ate-system.svc:8444}"
    WAKE_RETRY_ATTEMPTS="${WAKE_RETRY_ATTEMPTS:-16}"
    WAKE_RETRY_DELAY_SECONDS="${WAKE_RETRY_DELAY_SECONDS:-2}"
    ;;
  *)
    echo "ERROR: unsupported CONTROLLER '${CONTROLLER}' (supported: substrate, ax)" >&2
    usage >&2
    exit 1
    ;;
esac

if ! [[ "${LOCAL_PORT}" =~ ^[0-9]+$ ]] || (( LOCAL_PORT < 1 || LOCAL_PORT > 65535 )); then
  echo "ERROR: LOCAL_PORT must be an integer in 1..65535, got '${LOCAL_PORT}'" >&2
  exit 1
fi

if [[ "${MODE}" == "port-forward" ]]; then
  require_cmd kubectl
  case "${FRONTEND}" in
    adk-web)
      echo "==> Forwarding svc/adk-web (${ADK_NAMESPACE}) -> http://localhost:${LOCAL_PORT}/dev-ui/"
      exec kubectl -n "${ADK_NAMESPACE}" port-forward svc/adk-web "${LOCAL_PORT}:8000"
      ;;
    kagent)
      echo "==> Forwarding svc/kagent-ui (${KAGENT_NAMESPACE}) -> http://localhost:${LOCAL_PORT}"
      exec kubectl -n "${KAGENT_NAMESPACE}" port-forward svc/kagent-ui "${LOCAL_PORT}:8080"
      ;;
    librechat)
      echo "==> Forwarding svc/librechat (${NAMESPACE}) -> http://localhost:${LOCAL_PORT}"
      exec kubectl -n "${NAMESPACE}" port-forward svc/librechat "${LOCAL_PORT}:3080"
      ;;
  esac
fi

normalize_image_registry

SESSION_ROUTER_IMAGE="${SESSION_ROUTER_IMAGE:-${IMAGE_REGISTRY}/session-router:${IMAGE_TAG}}"
ADK_WEB_IMAGE="${ADK_WEB_IMAGE:-${IMAGE_REGISTRY}/always-on-adk-web:${IMAGE_TAG}}"

export NAMESPACE ADK_NAMESPACE KAGENT_NAMESPACE APP_PART_OF LIBRECHAT_CONFIG_MAP
export SESSION_ROUTER_IMAGE LIBRECHAT_IMAGE MONGODB_IMAGE ADK_WEB_IMAGE
export LIBRECHAT_DOMAIN_CLIENT LIBRECHAT_DOMAIN_SERVER
export GATEWAY_ATE_API_ENDPOINT ATENET_ADDR
export CONTROLLER AX_SERVER_URL AX_GATEWAY_NAME AX_APPLY_CMD
export AI_GATEWAY AI_GATEWAY_NAMESPACE MODEL_BASE_URL AI_GATEWAY_HOST AI_GATEWAY_PORT
export ACTOR_PORT ROUTER_CONNECT_URL EGRESS_POLICY_PATH HERMES_TOOLSETS
export WAKE_RETRY_ATTEMPTS WAKE_RETRY_DELAY_SECONDS
export INTERACTIVE_ATESPACE ACTOR_TEMPLATE ACTOR_TEMPLATES MODEL_NAME GUIDE_NAME

VARS='${NAMESPACE} ${ADK_NAMESPACE} ${KAGENT_NAMESPACE} ${APP_PART_OF} ${LIBRECHAT_CONFIG_MAP} ${SESSION_ROUTER_IMAGE} ${LIBRECHAT_IMAGE} ${MONGODB_IMAGE} ${ADK_WEB_IMAGE} ${LIBRECHAT_DOMAIN_CLIENT} ${LIBRECHAT_DOMAIN_SERVER} ${GATEWAY_ATE_API_ENDPOINT} ${ATENET_ADDR} ${CONTROLLER} ${AX_SERVER_URL} ${AX_GATEWAY_NAME} ${AX_APPLY_CMD} ${AI_GATEWAY} ${MODEL_BASE_URL} ${ACTOR_PORT} ${ROUTER_CONNECT_URL} ${EGRESS_POLICY_PATH} ${HERMES_TOOLSETS} ${WAKE_RETRY_ATTEMPTS} ${WAKE_RETRY_DELAY_SECONDS} ${INTERACTIVE_ATESPACE} ${ACTOR_TEMPLATE} ${ACTOR_TEMPLATES} ${MODEL_NAME} ${GUIDE_NAME}'

render_kagent_bridge_configmap() {
  require_cmd python3
  python3 - "${KAGENT_NAMESPACE}" "${GUIDE_NAME}" "${DEMO_DIR}/frontends/kagent/a2a_bridge.py" <<'PY'
import pathlib
import sys

ns, guide, src_path = sys.argv[1], sys.argv[2], sys.argv[3]
src = pathlib.Path(src_path).read_text(encoding="utf-8")
indented = "\n".join(("    " + line) if line else "" for line in src.splitlines())
print(
    f"""apiVersion: v1
kind: ConfigMap
metadata:
  name: session-router-a2a-bridge
  namespace: {ns}
  labels:
    app.kubernetes.io/part-of: always-on-sandboxed-agent
    llm-d.ai/guide: {guide}
data:
  a2a_bridge.py: |
{indented}"""
)
PY
}

if [[ "${MODE}" == "dry-run" ]]; then
  if [[ "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
    deploy_ai_gateway \
      --gateway "${AI_GATEWAY}" \
      --namespace "${AI_GATEWAY_NAMESPACE}" \
      --llmd-namespace "${NAMESPACE}" \
      --model "${MODEL_NAME}" \
      --api-key "${AI_GATEWAY_API_KEY}" \
      --dry-run
    echo "---"
  fi
  if [[ "${SKIP_ROUTER}" != "true" ]]; then
    render_template "${ROUTER_MANIFEST}" "${VARS}"
    echo "---"
  fi
  case "${FRONTEND}" in
    adk-web)
      render_template "${DEMO_DIR}/frontends/adk-web/adk-web.yaml" "${VARS}"
      ;;
    kagent)
      render_template "${REPO_ROOT}/shared/frontends/kagent/values-base.yaml" "${VARS}"
      echo "---"
      render_template "${DEMO_DIR}/frontends/kagent/values.yaml" "${VARS}"
      echo "---"
      render_kagent_bridge_configmap
      echo "---"
      render_template "${DEMO_DIR}/frontends/kagent/kagent-agent.yaml" "${VARS}"
      ;;
    librechat)
      render_template "${DEMO_DIR}/frontends/librechat/librechat-config.yaml" "${VARS}"
      echo "---"
      render_template "${REPO_ROOT}/shared/frontends/librechat/base.yaml" "${VARS}"
      ;;
  esac
  exit 0
fi

require_cmd kubectl

if [[ "${MODE}" == "teardown" ]]; then
  case "${FRONTEND}" in
    adk-web)
      echo "==> Removing Google ADK Web from namespace ${ADK_NAMESPACE}..."
      render_template "${DEMO_DIR}/frontends/adk-web/adk-web.yaml" "${VARS}" | kubectl -n "${ADK_NAMESPACE}" delete --ignore-not-found=true -f -
      ;;
    kagent)
      echo "==> Removing kagent Agent CR and A2A bridge from namespace ${KAGENT_NAMESPACE}..."
      render_template "${DEMO_DIR}/frontends/kagent/kagent-agent.yaml" "${VARS}" | kubectl delete --ignore-not-found=true -f -
      render_kagent_bridge_configmap | kubectl delete --ignore-not-found=true -f -
      uninstall_kagent_helm --namespace "${KAGENT_NAMESPACE}"
      ;;
    librechat)
      echo "==> Removing LibreChat + MongoDB from namespace ${NAMESPACE}..."
      render_template "${REPO_ROOT}/shared/frontends/librechat/base.yaml" "${VARS}" | kubectl -n "${NAMESPACE}" delete --ignore-not-found=true -f -
      render_template "${DEMO_DIR}/frontends/librechat/librechat-config.yaml" "${VARS}" | kubectl -n "${NAMESPACE}" delete --ignore-not-found=true -f -
      ;;
  esac
  if [[ "${SKIP_ROUTER}" != "true" ]]; then
    echo "==> Removing session-router (controller=${CONTROLLER}) from namespace ${NAMESPACE}..."
    render_template "${ROUTER_MANIFEST}" "${VARS}" | kubectl -n "${NAMESPACE}" delete --ignore-not-found=true -f -
  fi
  if [[ "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
    teardown_ai_gateway \
      --gateway "${AI_GATEWAY}" \
      --namespace "${AI_GATEWAY_NAMESPACE}" \
      --llmd-namespace "${NAMESPACE}" \
      --model "${MODEL_NAME}"
  fi
  exit 0
fi

if ! kubectl get namespace "${NAMESPACE}" >/dev/null 2>&1; then
  echo "ERROR: cannot access namespace '${NAMESPACE}'. Create it or check cluster credentials first." >&2
  exit 1
fi

if [[ "${FRONTEND}" == "kagent" || "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
  require_cmd helm
fi

if [[ "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
  deploy_ai_gateway \
    --gateway "${AI_GATEWAY}" \
    --namespace "${AI_GATEWAY_NAMESPACE}" \
    --llmd-namespace "${NAMESPACE}" \
    --model "${MODEL_NAME}" \
    --api-key "${AI_GATEWAY_API_KEY}"
fi

if [[ "${AI_GATEWAY}" != "none" && -n "$(trim_ws "${AI_GATEWAY_API_KEY}")" ]]; then
  echo "==> Syncing Secret/ai-gateway-api-key in namespace ${NAMESPACE}..."
  kubectl -n "${NAMESPACE}" create secret generic ai-gateway-api-key \
    --from-literal=AI_GATEWAY_API_KEY="${AI_GATEWAY_API_KEY}" \
    --dry-run=client -o yaml | kubectl apply -f -
fi

if [[ "${SKIP_ROUTER}" == "true" ]]; then
  echo "==> SKIP_ROUTER=true: leaving session-router in ${NAMESPACE} unchanged."
else
  echo "==> Applying session-router (controller=${CONTROLLER}, atespace=${INTERACTIVE_ATESPACE}) to namespace ${NAMESPACE}..."
  render_template "${ROUTER_MANIFEST}" "${VARS}" | kubectl -n "${NAMESPACE}" apply -f -
  kubectl -n "${NAMESPACE}" rollout status deployment/session-router --timeout=180s
fi

case "${FRONTEND}" in
  adk-web)
    kubectl create namespace "${ADK_NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -
    echo "==> Applying Google ADK Web frontend to namespace ${ADK_NAMESPACE} (session-router in ${NAMESPACE})..."
    render_template "${DEMO_DIR}/frontends/adk-web/adk-web.yaml" "${VARS}" | kubectl -n "${ADK_NAMESPACE}" apply -f -
    kubectl -n "${ADK_NAMESPACE}" rollout status deployment/adk-web --timeout=300s
    ;;
  kagent)
    TMP_VALUES_BASE="$(mktemp -t kagent-values-base-XXXXXX.yaml)"
    TMP_VALUES_DEMO="$(mktemp -t kagent-values-demo-XXXXXX.yaml)"
    trap 'rm -f "${TMP_VALUES_BASE}" "${TMP_VALUES_DEMO}"' EXIT
    render_template "${REPO_ROOT}/shared/frontends/kagent/values-base.yaml" "${VARS}" > "${TMP_VALUES_BASE}"
    render_template "${DEMO_DIR}/frontends/kagent/values.yaml" "${VARS}" > "${TMP_VALUES_DEMO}"
    install_kagent_helm \
      --namespace "${KAGENT_NAMESPACE}" \
      --version "${KAGENT_VERSION}" \
      -f "${TMP_VALUES_BASE}" \
      -f "${TMP_VALUES_DEMO}"
    echo "==> Applying kagent A2A bridge and Agent CR in ${KAGENT_NAMESPACE}..."
    render_kagent_bridge_configmap | kubectl apply -f -
    render_template "${DEMO_DIR}/frontends/kagent/kagent-agent.yaml" "${VARS}" | kubectl apply -f -
    kubectl -n "${KAGENT_NAMESPACE}" rollout status deployment/always-on-agent --timeout=180s
    ;;
  librechat)
    echo "==> Applying LibreChat + MongoDB frontend to namespace ${NAMESPACE}..."
    render_template "${DEMO_DIR}/frontends/librechat/librechat-config.yaml" "${VARS}" | kubectl -n "${NAMESPACE}" apply -f -
    render_template "${REPO_ROOT}/shared/frontends/librechat/base.yaml" "${VARS}" | kubectl -n "${NAMESPACE}" apply -f -

    echo "==> Waiting for LibreChat + MongoDB rollouts in ${NAMESPACE}..."
    kubectl -n "${NAMESPACE}" rollout status deployment/mongodb --timeout=180s
    kubectl -n "${NAMESPACE}" rollout status deployment/librechat --timeout=180s
    ;;
esac

echo "==> Deployment complete (${FRONTEND}, controller=${CONTROLLER}, ai-gateway=${AI_GATEWAY}). Open locally on port ${LOCAL_PORT}:"
echo "    make -C demos/always-on-sandboxed-agent port-forward FRONTEND=${FRONTEND}"
if [[ "${AI_GATEWAY}" != "none" ]]; then
  echo "    Inference upstream: ${MODEL_BASE_URL} (egress target ${AI_GATEWAY_HOST}:${AI_GATEWAY_PORT})"
  if [[ "${CONTROLLER}" == "ax" ]]; then
    echo "    Ensure AX Gateway '${AX_GATEWAY_NAME}' is applied via deploy/ax/gateway-ai-gateway-egress.yaml.tmpl."
  else
    echo "    Ensure ConfigMap/interactive-egress-policy allows HTTP egress to ${AI_GATEWAY_HOST}:${AI_GATEWAY_PORT}."
  fi
fi
if [[ "${FRONTEND}" == "adk-web" ]]; then
  echo "    Open http://localhost:${LOCAL_PORT}/dev-ui/"
else
  echo "    Open http://localhost:${LOCAL_PORT}"
fi
