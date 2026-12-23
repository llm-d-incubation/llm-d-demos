#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Idempotent Kubernetes deployment script for the Disaggregated Coding Agent
# (Topology 2 Part 1: zero custom Go services).
#
# Routes inference to upstream llm-d EPP (default: --ai-gateway none ->
# ${EPP_URL}/v1) or through an optional symmetric AI Model Gateway
# (--ai-gateway kong|litellm) and routes sandboxed tool calls directly to
# upstream agent-substrate/env (`ate-env-api`) native Streamable HTTP MCP
# (${ATE_ENV_URL}/v1alpha/envs/${ENV_ID}/mcp).
#
# Supports:
#   --frontend <adk-web|kagent|librechat>  Required frontend (no default)
#   --ai-gateway <none|kong|litellm>       Optional AI Model Gateway in front of llm-d (default: none)
#   --ai-gateway-namespace <ns>            Namespace for Kong or LiteLLM (default: ai-gateway)
#   --deploy-ai-gateway                    Also install/render/teardown the selected AI Model Gateway
#   --dry-run                              Render manifests offline and verify vars
#   --teardown                             Delete deployed workloads
#   --skip-build                           Skip adk-web container image build/push
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${DEMO_DIR}/../.." && pwd)"

# shellcheck source=../../shared/deploy/lib.sh
source "${REPO_ROOT}/shared/deploy/lib.sh"

usage() {
  cat <<'EOF'
Usage: deploy/deploy.sh --frontend <adk-web|kagent|librechat> [options]

Options:
  --frontend <name>                 Frontend to deploy/render/teardown (required: adk-web, kagent, librechat)
  --ai-gateway <none|kong|litellm>  Optional AI Model Gateway in front of llm-d (default: none)
  --ai-gateway-namespace <ns>       Namespace for Kong or LiteLLM (default: ai-gateway)
  --deploy-ai-gateway               Also install/render/teardown the selected AI Model Gateway
  --dry-run                         Render manifests offline and verify template variables
  --teardown                        Delete deployed workloads
  --skip-build                      Skip building/pushing the adk-web container image
  -h, --help                        Show this usage message
EOF
}

KUBE_CONTEXT="${KUBE_CONTEXT:-}"
NAMESPACE="${NAMESPACE:-topo2-agent}"
ADK_NAMESPACE="${ADK_NAMESPACE:-${NAMESPACE}}"
KAGENT_NAMESPACE="${KAGENT_NAMESPACE:-kagent}"
KAGENT_VERSION="${KAGENT_VERSION:-1.1.0}"
KAGENT_HARNESS_NAME="${KAGENT_HARNESS_NAME:-kagent-default}"
ENV_ID="${ENV_ID:-topo2-sandbox}"
MODEL_NAME="${MODEL_NAME:-Qwen/Qwen3-32B}"
FRONTEND="${FRONTEND:-}"

LLMD_NAMESPACE="${LLMD_NAMESPACE:-llm-d-agent-substrate}"
AI_GATEWAY="${AI_GATEWAY:-none}"
AI_GATEWAY_NAMESPACE="${AI_GATEWAY_NAMESPACE:-ai-gateway}"
DEPLOY_AI_GATEWAY="${DEPLOY_AI_GATEWAY:-false}"
AI_GATEWAY_API_KEY="$(trim_ws "${AI_GATEWAY_API_KEY:-}")"
LLM_API_KEY="$(trim_ws "${LLM_API_KEY:-}")"

EPP_URL="${EPP_URL:-}"
ATE_ENV_URL="${ATE_ENV_URL:-http://ate-env-api.ate-env.svc.cluster.local:7777}"

normalize_image_registry "your-registry.example.com/your-project/llmd-demos"
IMAGE_TAG="${IMAGE_TAG:-latest}"
ADK_WEB_IMAGE="${ADK_WEB_IMAGE:-${IMAGE_REGISTRY}/topo2-adk-web:${IMAGE_TAG}}"

APP_PART_OF="${APP_PART_OF:-disaggregated-coding-agent}"
LIBRECHAT_CONFIG_MAP="${LIBRECHAT_CONFIG_MAP:-librechat-topo2-config}"
LIBRECHAT_IMAGE="${LIBRECHAT_IMAGE:-ghcr.io/librechat-ai/librechat:v0.8.9}"
MONGODB_IMAGE="${MONGODB_IMAGE:-mongo:8.0.40}"
LIBRECHAT_DOMAIN_CLIENT="${LIBRECHAT_DOMAIN_CLIENT:-http://localhost:3080}"
LIBRECHAT_DOMAIN_SERVER="${LIBRECHAT_DOMAIN_SERVER:-http://localhost:3080}"

MODE="apply"
SKIP_BUILD="false"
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
    --skip-build)
      SKIP_BUILD="true"
      shift
      ;;
    --deploy-ai-gateway)
      DEPLOY_AI_GATEWAY="true"
      shift
      ;;
    --ai-gateway)
      if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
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
    --frontend)
      if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
        echo "ERROR: --frontend requires a value (adk-web|kagent|librechat)" >&2
        usage >&2
        exit 1
      fi
      FRONTEND="$2"
      shift 2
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

case "$(trim_ws "${DEPLOY_AI_GATEWAY}")" in
  true|1|yes)
    DEPLOY_AI_GATEWAY="true"
    ;;
  ""|false|0|no)
    DEPLOY_AI_GATEWAY="false"
    ;;
  *)
    echo "ERROR: invalid DEPLOY_AI_GATEWAY '${DEPLOY_AI_GATEWAY}' (expected true|false)" >&2
    usage >&2
    exit 1
    ;;
esac

require_frontend "${FRONTEND}" usage
validate_ai_gateway "${AI_GATEWAY}" usage

if [[ "${DEPLOY_AI_GATEWAY}" == "true" && "${AI_GATEWAY}" == "none" ]]; then
  echo "ERROR: --deploy-ai-gateway requires --ai-gateway <kong|litellm>" >&2
  usage >&2
  exit 1
fi

if [[ "${AI_GATEWAY}" != "none" || -z "$(trim_ws "${EPP_URL}")" ]]; then
  EPP_V1_URL="$(ai_gateway_upstream_url "${AI_GATEWAY}" "${AI_GATEWAY_NAMESPACE}" "${LLMD_NAMESPACE}")"
  EPP_URL="${EPP_V1_URL%/v1}"
else
  EPP_URL="${EPP_URL%/}"
  EPP_URL="${EPP_URL%/v1}"
fi

HAS_EXPLICIT_API_KEY="false"
if [[ -n "${AI_GATEWAY_API_KEY}" ]]; then
  LLM_API_KEY="${AI_GATEWAY_API_KEY}"
  HAS_EXPLICIT_API_KEY="true"
elif [[ -n "${LLM_API_KEY}" ]]; then
  HAS_EXPLICIT_API_KEY="true"
else
  LLM_API_KEY="topo2-local-key"
fi

export NAMESPACE ADK_NAMESPACE KAGENT_NAMESPACE KAGENT_HARNESS_NAME ENV_ID MODEL_NAME
export LLMD_NAMESPACE AI_GATEWAY AI_GATEWAY_NAMESPACE AI_GATEWAY_API_KEY LLM_API_KEY
export EPP_URL ATE_ENV_URL ADK_WEB_IMAGE
export APP_PART_OF LIBRECHAT_CONFIG_MAP LIBRECHAT_IMAGE MONGODB_IMAGE LIBRECHAT_DOMAIN_CLIENT LIBRECHAT_DOMAIN_SERVER

VARS='${NAMESPACE} ${ADK_NAMESPACE} ${KAGENT_NAMESPACE} ${KAGENT_HARNESS_NAME} ${ENV_ID} ${MODEL_NAME} ${EPP_URL} ${ATE_ENV_URL} ${ADK_WEB_IMAGE} ${LLM_API_KEY} ${APP_PART_OF} ${LIBRECHAT_CONFIG_MAP} ${LIBRECHAT_IMAGE} ${MONGODB_IMAGE} ${LIBRECHAT_DOMAIN_CLIENT} ${LIBRECHAT_DOMAIN_SERVER}'

BASE_MANIFESTS=(
  "${SCRIPT_DIR}/00-namespace.yaml"
)
SHARED_LIBRECHAT_BASE="${REPO_ROOT}/shared/frontends/librechat/base.yaml"
SHARED_KAGENT_VALUES="${REPO_ROOT}/shared/frontends/kagent/values-base.yaml"

if [[ "${MODE}" == "dry-run" ]]; then
  if [[ "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
    printf '%s\n' "---" "# Rendered: shared/ai-gateway/${AI_GATEWAY}"
    deploy_ai_gateway \
      --gateway "${AI_GATEWAY}" \
      --namespace "${AI_GATEWAY_NAMESPACE}" \
      --llmd-namespace "${LLMD_NAMESPACE}" \
      --model "${MODEL_NAME}" \
      --api-key "${LLM_API_KEY}" \
      --dry-run
  fi
  for m in "${BASE_MANIFESTS[@]}"; do
    printf '%s\n' "---" "# Rendered: $(basename "${m}")"
    render_template "${m}" "${VARS}"
  done
  case "${FRONTEND}" in
    adk-web)
      printf '%s\n' "---" "# Rendered: frontends/adk-web/adk-web.yaml"
      render_template "${DEMO_DIR}/frontends/adk-web/adk-web.yaml" "${VARS}"
      ;;
    kagent)
      printf '%s\n' "---" "# Rendered: shared/frontends/kagent/values-base.yaml"
      render_template "${SHARED_KAGENT_VALUES}" "${VARS}"
      printf '%s\n' "---" "# Rendered: frontends/kagent/values.yaml"
      render_template "${DEMO_DIR}/frontends/kagent/values.yaml" "${VARS}"
      printf '%s\n' "---" "# Rendered: frontends/kagent/kagent-topo2-agent.yaml"
      render_template "${DEMO_DIR}/frontends/kagent/kagent-topo2-agent.yaml" "${VARS}"
      ;;
    librechat)
      printf '%s\n' "---" "# Rendered: frontends/librechat/librechat-config.yaml"
      render_template "${DEMO_DIR}/frontends/librechat/librechat-config.yaml" "${VARS}"
      printf '%s\n' "---" "# Rendered: shared/frontends/librechat/base.yaml"
      render_template "${SHARED_LIBRECHAT_BASE}" "${VARS}"
      ;;
  esac
  exit 0
fi

require_cmd kubectl

KCTL=(kubectl)
if [[ -n "${KUBE_CONTEXT}" ]]; then
  KCTL+=(--context="${KUBE_CONTEXT}")
fi

if [[ "${MODE}" == "teardown" ]]; then
  echo "==> Removing Topology 2 frontend (${FRONTEND}) and namespace resources from ${NAMESPACE}..."
  case "${FRONTEND}" in
    adk-web)
      render_template "${DEMO_DIR}/frontends/adk-web/adk-web.yaml" "${VARS}" | "${KCTL[@]}" delete --ignore-not-found=true -f -
      ;;
    kagent)
      render_template "${DEMO_DIR}/frontends/kagent/kagent-topo2-agent.yaml" "${VARS}" | "${KCTL[@]}" delete --ignore-not-found=true -f -
      uninstall_kagent_helm --namespace "${KAGENT_NAMESPACE}" --kube-context "${KUBE_CONTEXT}"
      ;;
    librechat)
      render_template "${SHARED_LIBRECHAT_BASE}" "${VARS}" | "${KCTL[@]}" delete --ignore-not-found=true -f -
      render_template "${DEMO_DIR}/frontends/librechat/librechat-config.yaml" "${VARS}" | "${KCTL[@]}" delete --ignore-not-found=true -f -
      ;;
  esac
  for m in "${BASE_MANIFESTS[@]}"; do
    render_template "${m}" "${VARS}" | "${KCTL[@]}" delete --ignore-not-found=true -f -
  done
  if [[ "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
    teardown_ai_gateway \
      --gateway "${AI_GATEWAY}" \
      --namespace "${AI_GATEWAY_NAMESPACE}" \
      --llmd-namespace "${LLMD_NAMESPACE}" \
      --model "${MODEL_NAME}" \
      --kube-context "${KUBE_CONTEXT}"
  fi
  exit 0
fi

if [[ "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
  echo "==> Deploying AI Model Gateway (${AI_GATEWAY}) in namespace ${AI_GATEWAY_NAMESPACE}..."
  deploy_ai_gateway \
    --gateway "${AI_GATEWAY}" \
    --namespace "${AI_GATEWAY_NAMESPACE}" \
    --llmd-namespace "${LLMD_NAMESPACE}" \
    --model "${MODEL_NAME}" \
    --api-key "${AI_GATEWAY_API_KEY}" \
    --db-password "${LITELLM_DB_PASSWORD:-}" \
    --kube-context "${KUBE_CONTEXT}"
elif [[ "${AI_GATEWAY}" != "none" && "${HAS_EXPLICIT_API_KEY}" != "true" ]]; then
  echo "WARNING: --ai-gateway ${AI_GATEWAY} selected without AI_GATEWAY_API_KEY; set AI_GATEWAY_API_KEY so ${FRONTEND} authenticates with ${AI_GATEWAY}." >&2
fi

if [[ "${FRONTEND}" == "adk-web" && "${SKIP_BUILD}" != "true" ]]; then
  echo "==> [1/3] Building and pushing ADK Web frontend image (${ADK_WEB_IMAGE})"
  require_cmd docker
  (
    cd "${DEMO_DIR}"
    docker build -t "${ADK_WEB_IMAGE}" frontends/adk-web
    docker push "${ADK_WEB_IMAGE}"
  )
else
  echo "==> [1/3] Skipping container build (zero custom Go services; FRONTEND=${FRONTEND})"
fi

echo "==> [2/3] Applying namespace (${NAMESPACE})"
render_template "${SCRIPT_DIR}/00-namespace.yaml" "${VARS}" | "${KCTL[@]}" apply -f -

if ! "${KCTL[@]}" -n ate-env get svc ate-env-api >/dev/null 2>&1; then
  echo "WARNING: svc/ate-env-api not found in namespace 'ate-env'. Ensure upstream agent-substrate/env is deployed and reachable at ${ATE_ENV_URL}, and create env '${ENV_ID}' via 'ate-env create ${ENV_ID}'." >&2
fi

echo "==> [3/3] Deploying frontend (${FRONTEND}) -> EPP=${EPP_URL}/v1, MCP=${ATE_ENV_URL}/v1alpha/envs/${ENV_ID}/mcp"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

case "${FRONTEND}" in
  adk-web)
    render_template "${DEMO_DIR}/frontends/adk-web/adk-web.yaml" "${VARS}" | "${KCTL[@]}" apply -f -
    "${KCTL[@]}" -n "${ADK_NAMESPACE}" rollout status deployment/topo2-adk-web --timeout=300s
    echo "==> ADK Web ready. Expose locally with:"
    echo "    kubectl -n ${ADK_NAMESPACE} port-forward svc/topo2-adk-web 8000:8000"
    ;;
  kagent)
    render_template "${SHARED_KAGENT_VALUES}" "${VARS}" > "${TMP_DIR}/kagent-values-base.yaml"
    render_template "${DEMO_DIR}/frontends/kagent/values.yaml" "${VARS}" > "${TMP_DIR}/kagent-values.yaml"
    # kagent v1.1.0 serves api.kagent.dev/v1alpha3 CRDs; ensure they are present
    # even on clusters that still carry legacy kagent.dev/v1alpha2 CRDs.
    if ! "${KCTL[@]}" get crd agents.api.kagent.dev >/dev/null 2>&1; then
      require_cmd helm
      HELM_CTX_ARGS=()
      if [[ -n "${KUBE_CONTEXT}" ]]; then
        HELM_CTX_ARGS=(--kube-context "${KUBE_CONTEXT}")
      fi
      echo "==> Installing kagent-crds ${KAGENT_VERSION} (api.kagent.dev/v1alpha3) into ${KAGENT_NAMESPACE}..."
      helm "${HELM_CTX_ARGS[@]}" upgrade --install kagent-crds \
        oci://ghcr.io/kagent-dev/kagent/helm/kagent-crds \
        --version "${KAGENT_VERSION}" \
        --namespace "${KAGENT_NAMESPACE}" \
        --create-namespace
    fi
    install_kagent_helm \
      --namespace "${KAGENT_NAMESPACE}" \
      --version "${KAGENT_VERSION}" \
      --kube-context "${KUBE_CONTEXT}" \
      -f "${TMP_DIR}/kagent-values-base.yaml" \
      -f "${TMP_DIR}/kagent-values.yaml"
    render_template "${DEMO_DIR}/frontends/kagent/kagent-topo2-agent.yaml" "${VARS}" | "${KCTL[@]}" apply -f -
    echo "==> kagent ready. Expose locally with:"
    echo "    kubectl -n ${KAGENT_NAMESPACE} port-forward svc/kagent-ui 8082:8080"
    ;;
  librechat)
    render_template "${DEMO_DIR}/frontends/librechat/librechat-config.yaml" "${VARS}" | "${KCTL[@]}" apply -f -
    render_template "${SHARED_LIBRECHAT_BASE}" "${VARS}" | "${KCTL[@]}" apply -f -
    "${KCTL[@]}" -n "${NAMESPACE}" rollout status deployment/mongodb --timeout=180s
    "${KCTL[@]}" -n "${NAMESPACE}" rollout status deployment/librechat --timeout=180s
    echo "==> LibreChat ready. Expose locally with:"
    echo "    kubectl -n ${NAMESPACE} port-forward svc/librechat 3080:3080"
    ;;
esac
