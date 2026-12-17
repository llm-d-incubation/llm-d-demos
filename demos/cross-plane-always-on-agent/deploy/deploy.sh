#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Idempotent Kubernetes deployment script for the Cross-Plane Always-On Agent
# delta overlay (Part 2):
#   - router-predictor-proxy (deploy/01-router-predictor.yaml)
#   - shared xplane CPO in Topology 1 mode (deploy/02-cpo.yaml)
#
# Reuses Part 1 (`../always-on-sandboxed-agent/`) for base manifests and
# symmetric frontends (`adk-web`, `kagent`, `librechat`; no default).
#
# Supports `--base-dir <path>`, `--frontend adk-web|kagent|librechat`,
# `--with-base`, `--overlay-only`, `--dry-run`, and `--teardown`.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${DEMO_DIR}/../.." && pwd)"

# shellcheck source=../../shared/deploy/lib.sh
source "${REPO_ROOT}/shared/deploy/lib.sh"

BASE_DIR="${BASE_DIR:-${DEMO_DIR}/../always-on-sandboxed-agent}"
BASE_DIR_EXPLICIT=0
FRONTEND="${FRONTEND:-}"
WITH_BASE=0
OVERLAY_ONLY=0
MODE="apply"

NAMESPACE="${NAMESPACE:-llm-d-agent-substrate}"
LLMD_NAMESPACE="${LLMD_NAMESPACE:-llm-d-agent-substrate}"
# Default upstream atespace and template (templates installed in agent-hermes-interactive: hermes, opencode).
# Override INTERACTIVE_ATESPACE / ACTOR_TEMPLATE for another harness or custom template.
INTERACTIVE_ATESPACE="${INTERACTIVE_ATESPACE:-agent-hermes-interactive}"
ACTOR_TEMPLATE="${ACTOR_TEMPLATE:-hermes}"
MODEL_NAME="${MODEL_NAME:-Qwen/Qwen3-32B}"
GUIDE_NAME="${GUIDE_NAME:-agent-substrate}"

IMAGE_TAG="${IMAGE_TAG:-latest}"

# Standardize on upstream guides/agent-substrate/router service DNS in LLMD_NAMESPACE (:80 for Plane A);
# router-predictor-proxy (:8086) implements SessionControlAPI for Plane B KV offload/prewarm.
UPSTREAM_LLMD_URL="${UPSTREAM_LLMD_URL:-http://agent-substrate-epp.${LLMD_NAMESPACE}.svc.cluster.local:80}"
SESSION_CONTROL_URL="${SESSION_CONTROL_URL:-http://router-predictor-proxy:8086}"
CPO_ACTOR_BACKEND="${CPO_ACTOR_BACKEND:-ateapi-http}"
ATE_GRPC_ENDPOINT="${ATE_GRPC_ENDPOINT:-api.ate-system.svc:443}"
ATE_API_ENDPOINT="${ATE_API_ENDPOINT:-http://127.0.0.1:8089}"
ATENET_ADDR="${ATENET_ADDR:-atenet-router.ate-system.svc:443}"
WAKE_URL_TEMPLATE="${WAKE_URL_TEMPLATE:-}"
TRACELAB_DATASET_FILE="${TRACELAB_DATASET_FILE:-${DEMO_DIR}/data/replay_sessions.jsonl}"

usage() {
  cat <<'EOF'
Usage: deploy.sh [options]

Deploy or preview the Part 2 cross-plane overlay (router-predictor-proxy + xplane CPO)
layered on top of Part 1 (../always-on-sandboxed-agent/).

Options:
  --base-dir <path>                 Path to Part 1 demo (default: ../always-on-sandboxed-agent)
  --frontend <adk-web|kagent|librechat>
                                    Frontend passed to Part 1 base (required when Part 1 is
                                    invoked via --with-base or apply without --overlay-only)
  --with-base                       Include Part 1 base manifests in --dry-run or --teardown
  --overlay-only                    In apply mode, skip Part 1 deploy (requires Part 1 running)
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
XPLANE_IMAGE="${XPLANE_IMAGE:-${CPO_IMAGE:-${IMAGE_REGISTRY}/xplane:v0.1.0}}"
ATEAPI_HTTP_BRIDGE_IMAGE="${ATEAPI_HTTP_BRIDGE_IMAGE:-${IMAGE_REGISTRY}/ateapi-http-bridge:${IMAGE_TAG}}"

export NAMESPACE LLMD_NAMESPACE INTERACTIVE_ATESPACE ACTOR_TEMPLATE MODEL_NAME GUIDE_NAME
export IMAGE_REGISTRY IMAGE_REPO IMAGE_TAG
export ROUTER_PREDICTOR_IMAGE XPLANE_IMAGE ATEAPI_HTTP_BRIDGE_IMAGE
export UPSTREAM_LLMD_URL SESSION_CONTROL_URL WAKE_URL_TEMPLATE
export CPO_ACTOR_BACKEND ATE_API_ENDPOINT ATE_GRPC_ENDPOINT ATENET_ADDR

VARS='${ROUTER_PREDICTOR_IMAGE} ${XPLANE_IMAGE} ${ATEAPI_HTTP_BRIDGE_IMAGE} ${UPSTREAM_LLMD_URL} ${SESSION_CONTROL_URL} ${WAKE_URL_TEMPLATE} ${CPO_ACTOR_BACKEND} ${ATE_API_ENDPOINT} ${ATE_GRPC_ENDPOINT} ${INTERACTIVE_ATESPACE}'

MANIFESTS=(
  "${SCRIPT_DIR}/01-router-predictor.yaml"
  "${SCRIPT_DIR}/02-cpo.yaml"
)

if [[ "${MODE}" == "dry-run" ]]; then
  if (( WITH_BASE == 1 )); then
    "${BASE_DIR}/deploy/deploy.sh" --frontend "${FRONTEND}" --dry-run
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
  for manifest in "${MANIFESTS[@]}"; do
    render_template "${manifest}" "${VARS}" | kubectl -n "${NAMESPACE}" delete --ignore-not-found=true -f -
  done
  kubectl -n "${NAMESPACE}" delete configmap tracelab-replay-dataset --ignore-not-found=true
  if (( WITH_BASE == 1 )); then
    echo "==> Removing Part 1 base workloads from ${BASE_DIR}..."
    "${BASE_DIR}/deploy/deploy.sh" --frontend "${FRONTEND}" --teardown
  fi
  exit 0
fi

if ! kubectl get namespace "${NAMESPACE}" >/dev/null 2>&1; then
  echo "ERROR: cannot access namespace '${NAMESPACE}'. Create it or verify cluster auth first." >&2
  exit 1
fi

if (( OVERLAY_ONLY == 1 )); then
  if ! kubectl -n "${NAMESPACE}" get svc session-router >/dev/null 2>&1; then
    echo "ERROR: Part 1 prerequisite svc/session-router not found in namespace '${NAMESPACE}'." >&2
    echo "       Deploy Part 1 (${BASE_DIR}) first, or omit --overlay-only." >&2
    exit 1
  fi
else
  require_base_deploy
  echo "==> Deploying Part 1 base stack from ${BASE_DIR} (frontend=${FRONTEND})..."
  "${BASE_DIR}/deploy/deploy.sh" --frontend "${FRONTEND}"
fi

sync_tracelab_configmap "${NAMESPACE}" "${TRACELAB_DATASET_FILE}" kubectl

for manifest in "${MANIFESTS[@]}"; do
  echo "==> Applying $(basename "${manifest}")"
  render_template "${manifest}" "${VARS}" | kubectl -n "${NAMESPACE}" apply -f -
done

echo "==> Waiting for Part 2 cross-plane rollouts in ${NAMESPACE}..."
kubectl -n "${NAMESPACE}" rollout status deployment/router-predictor-proxy --timeout=120s
kubectl -n "${NAMESPACE}" rollout status deployment/cpo --timeout=120s

echo "==> Cross-plane overlay deployed in ${NAMESPACE}:"
echo "    xplane CPO:            svc/cpo:8085 (data), svc/cpo:9090 (admin)"
echo "    router-predictor-proxy: svc/router-predictor-proxy:8086"
echo "    Grafana dashboard:     deploy/observability/grafana-cross-plane-dashboard.json"
