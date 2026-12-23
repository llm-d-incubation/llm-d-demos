#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Idempotent Kubernetes deployment script for Cross-Plane Disaggregated Agent
# Optimization (Topology 2, Part 2).
#
# Deploys the custom Go cross-plane services (infer-gateway, tool-executor,
# exec-actor), xplane orchestrator (ServiceAccount, Deployment, Service),
# cross-plane O1-O4 optimization overlay, fixed 4-slot topo2-gvisor-pool,
# topo2-stateless-pool, and bench-driver, optionally layering on top of
# ../disaggregated-coding-agent/.
#
# Supports:
#   --base-dir <path>                      Path to Part 1 base demo (default: ../disaggregated-coding-agent)
#   --frontend <adk-web|kagent|librechat>  Frontend passed to Part 1 base (required when base is invoked; no default)
#   --ai-gateway <none|kong|litellm>       Optional AI Model Gateway in front of llm-d (default: none)
#   --ai-gateway-namespace <ns>            Namespace for Kong or LiteLLM (default: ai-gateway)
#   --deploy-ai-gateway                    Also install/render/teardown the selected AI Model Gateway
#   --with-base                            In --dry-run / --teardown, also render or tear down Part 1 base
#   --overlay-only                         Deploy Part 2 overlay without invoking Part 1 base deploy
#   --skip-build                           Skip building/pushing Go container images
#   --patch-atenet-router                  Opt-in: patch ate-system/deploy/atenet-router SPIFFE allowlist directly
#   --dry-run                              Render manifests offline and verify variables
#   --teardown                             Remove Part 2 resources (add --with-base --frontend ... for Part 1)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${DEMO_DIR}/../.." && pwd)"
BASE_DIR="${BASE_DIR:-${DEMO_DIR}/../disaggregated-coding-agent}"

# shellcheck source=../../shared/deploy/lib.sh
source "${REPO_ROOT}/shared/deploy/lib.sh"

usage() {
  cat <<'EOF'
Usage: deploy/deploy.sh [options]

Options:
  --base-dir <path>                      Path to Part 1 base demo (default: ../disaggregated-coding-agent)
  --frontend <adk-web|kagent|librechat>  Frontend for Part 1 base (required when Part 1 base is invoked; no default)
  --ai-gateway <none|kong|litellm>       Optional AI Model Gateway in front of llm-d (default: none)
  --ai-gateway-namespace <ns>            Namespace for Kong or LiteLLM (default: ai-gateway)
  --deploy-ai-gateway                    Also install/render/teardown the selected AI Model Gateway
  --with-base                            In --dry-run or --teardown, also include Part 1 base (requires --frontend)
  --overlay-only                         Deploy Part 2 services/overlay only without invoking Part 1 base
  --skip-build                           Skip building/pushing Part 2 Go container images
  --patch-atenet-router                  Opt-in: patch ate-system/deploy/atenet-router SPIFFE allowlist directly
  --dry-run                              Render manifests offline and verify template variables
  --teardown                             Delete Part 2 resources (combine with --with-base --frontend <...> for Part 1)
  -h, --help                             Show this usage message
EOF
}

KUBE_CONTEXT="${KUBE_CONTEXT:-}"
NAMESPACE="${NAMESPACE:-topo2-agent}"
ADK_NAMESPACE="${ADK_NAMESPACE:-${NAMESPACE}}"
ATESPACE="${ATESPACE:-topo2-agent}"
ACTOR_TEMPLATE="${ACTOR_TEMPLATE:-topo2-exec-actor}"
MODEL_NAME="${MODEL_NAME:-Qwen/Qwen3-32B}"
FRONTEND="${FRONTEND:-}"

LLMD_NAMESPACE="${LLMD_NAMESPACE:-llm-d-agent-substrate}"
AI_GATEWAY="${AI_GATEWAY:-none}"
AI_GATEWAY_NAMESPACE="${AI_GATEWAY_NAMESPACE:-ai-gateway}"
DEPLOY_AI_GATEWAY="${DEPLOY_AI_GATEWAY:-false}"
AI_GATEWAY_API_KEY="$(trim_ws "${AI_GATEWAY_API_KEY:-}")"

EPP_URL="${EPP_URL:-}"
ATE_API_ENDPOINT="${ATE_API_ENDPOINT:-api.ate-system.svc:443}"
ATENET_ADDR="${ATENET_ADDR:-atenet-router.ate-system.svc:443}"

normalize_image_registry "your-registry.example.com/your-project/llmd-demos"
IMAGE_TAG="${IMAGE_TAG:-latest}"
XPLANE_TAG="${XPLANE_TAG:-v0.1.0}"
EXEC_ACTOR_IMAGE="${EXEC_ACTOR_IMAGE:-${IMAGE_REGISTRY}/topo2-exec-actor:${IMAGE_TAG}}"
TOOL_EXECUTOR_IMAGE="${TOOL_EXECUTOR_IMAGE:-${IMAGE_REGISTRY}/topo2-tool-executor:${IMAGE_TAG}}"
INFER_GATEWAY_IMAGE="${INFER_GATEWAY_IMAGE:-${IMAGE_REGISTRY}/topo2-infer-gateway:${IMAGE_TAG}}"
XPLANE_IMAGE="${XPLANE_IMAGE:-${IMAGE_REGISTRY}/xplane:${XPLANE_TAG}}"
ATEAPI_BRIDGE_IMAGE="${ATEAPI_BRIDGE_IMAGE:-${IMAGE_REGISTRY}/ateapi-http-bridge:${IMAGE_TAG}}"
BENCH_DRIVER_IMAGE="${BENCH_DRIVER_IMAGE:-${IMAGE_REGISTRY}/topo2-bench-driver:${IMAGE_TAG}}"
ATEWORKER_GVISOR_IMAGE="${ATEWORKER_GVISOR_IMAGE:-ghcr.io/agent-substrate/substrate/ateworker-gvisor:v1.0.0}"

TRACELAB_DATASET_FILE="${TRACELAB_DATASET_FILE:-${DEMO_DIR}/data/replay_sessions.jsonl}"
KUBECTL_ATE="${KUBECTL_ATE:-$(command -v kubectl-ate || echo "kubectl-ate")}"

MODE="apply"
WITH_BASE="false"
OVERLAY_ONLY="false"
SKIP_BUILD="false"
PATCH_ATENET_ROUTER="false"
BASE_FLAGS=()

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
      WITH_BASE="true"
      shift
      ;;
    --overlay-only)
      OVERLAY_ONLY="true"
      shift
      ;;
    --skip-build)
      SKIP_BUILD="true"
      BASE_FLAGS+=("$1")
      shift
      ;;
    --patch-atenet-router)
      PATCH_ATENET_ROUTER="true"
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
    --base-dir)
      if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
        echo "ERROR: --base-dir requires a path" >&2
        usage >&2
        exit 1
      fi
      BASE_DIR="$2"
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

if [[ "${WITH_BASE}" == "true" && "${OVERLAY_ONLY}" == "true" ]]; then
  echo "ERROR: --with-base and --overlay-only cannot be combined" >&2
  usage >&2
  exit 1
fi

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

NEEDS_BASE="false"
if [[ "${MODE}" == "apply" && "${OVERLAY_ONLY}" != "true" ]]; then
  NEEDS_BASE="true"
elif [[ ( "${MODE}" == "dry-run" || "${MODE}" == "teardown" ) && "${WITH_BASE}" == "true" ]]; then
  NEEDS_BASE="true"
fi

if [[ "${NEEDS_BASE}" == "true" ]]; then
  require_frontend "${FRONTEND}" usage
elif [[ -n "$(trim_ws "${FRONTEND}")" ]]; then
  require_frontend "${FRONTEND}" usage
fi

export NAMESPACE ADK_NAMESPACE ATESPACE ACTOR_TEMPLATE MODEL_NAME
export LLMD_NAMESPACE AI_GATEWAY AI_GATEWAY_NAMESPACE AI_GATEWAY_API_KEY
export EPP_URL ATE_API_ENDPOINT ATENET_ADDR
export EXEC_ACTOR_IMAGE TOOL_EXECUTOR_IMAGE INFER_GATEWAY_IMAGE XPLANE_IMAGE ATEAPI_BRIDGE_IMAGE BENCH_DRIVER_IMAGE ATEWORKER_GVISOR_IMAGE

VARS='${NAMESPACE} ${ATESPACE} ${ACTOR_TEMPLATE} ${MODEL_NAME} ${EPP_URL} ${AI_GATEWAY_API_KEY} ${ATE_API_ENDPOINT} ${ATENET_ADDR} ${EXEC_ACTOR_IMAGE} ${TOOL_EXECUTOR_IMAGE} ${INFER_GATEWAY_IMAGE} ${XPLANE_IMAGE} ${ATEAPI_BRIDGE_IMAGE} ${BENCH_DRIVER_IMAGE} ${ATEWORKER_GVISOR_IMAGE}'

DELTA_MANIFESTS=(
  "${SCRIPT_DIR}/00-pools-and-bench-driver.yaml"
  "${SCRIPT_DIR}/01-xplane-o1-o4-overlay.yaml"
)

invoke_base() {
  # Never export Part 2's ATESPACE or DEPLOY_AI_GATEWAY into Part 1's deploy script
  # (Part 2 deploys/renders/tears down the AI gateway once at the outer level).
  env -u ATESPACE DEPLOY_AI_GATEWAY=false "${BASE_DIR}/deploy/deploy.sh" \
    --ai-gateway "${AI_GATEWAY}" \
    --ai-gateway-namespace "${AI_GATEWAY_NAMESPACE}" \
    "$@"
}

if [[ "${MODE}" == "dry-run" ]]; then
  if [[ "${DEPLOY_AI_GATEWAY}" == "true" ]]; then
    printf '%s\n' "---" "# Rendered: shared/ai-gateway/${AI_GATEWAY}"
    deploy_ai_gateway \
      --gateway "${AI_GATEWAY}" \
      --namespace "${AI_GATEWAY_NAMESPACE}" \
      --llmd-namespace "${LLMD_NAMESPACE}" \
      --model "${MODEL_NAME}" \
      --api-key "${AI_GATEWAY_API_KEY:-topo2-local-key}" \
      --dry-run
  fi
  if [[ "${WITH_BASE}" == "true" ]]; then
    if [[ ! -x "${BASE_DIR}/deploy/deploy.sh" ]]; then
      echo "ERROR: --with-base requested but base script not found at ${BASE_DIR}/deploy/deploy.sh" >&2
      exit 1
    fi
    invoke_base --frontend "${FRONTEND}" --dry-run
  fi
  for m in "${DELTA_MANIFESTS[@]}"; do
    printf '%s\n' "---" "# Rendered Part 2: $(basename "${m}")"
    render_template "${m}" "${VARS}"
  done
  exit 0
fi

require_cmd kubectl

KCTL=(kubectl)
if [[ -n "${KUBE_CONTEXT}" ]]; then
  KCTL+=(--context="${KUBE_CONTEXT}")
fi

if [[ "${MODE}" == "teardown" ]]; then
  echo "==> Removing Part 2 cross-plane services, xplane, and benchmark resources from ${NAMESPACE}..."
  render_template "${SCRIPT_DIR}/01-xplane-o1-o4-overlay.yaml" "${VARS}" | "${KCTL[@]}" delete --ignore-not-found=true -f -
  render_template "${SCRIPT_DIR}/00-pools-and-bench-driver.yaml" "${VARS}" | "${KCTL[@]}" delete --ignore-not-found=true -f -
  "${KCTL[@]}" -n "${NAMESPACE}" delete configmap tracelab-replay-dataset --ignore-not-found=true
  if [[ "${WITH_BASE}" == "true" ]]; then
    if [[ ! -x "${BASE_DIR}/deploy/deploy.sh" ]]; then
      echo "ERROR: --with-base requested but base script not found at ${BASE_DIR}/deploy/deploy.sh" >&2
      exit 1
    fi
    invoke_base --frontend "${FRONTEND}" --teardown
  fi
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
elif [[ "${AI_GATEWAY}" != "none" && -z "${AI_GATEWAY_API_KEY}" ]]; then
  echo "WARNING: --ai-gateway ${AI_GATEWAY} selected without AI_GATEWAY_API_KEY; ensure callers send Authorization/apikey headers or export AI_GATEWAY_API_KEY." >&2
fi

if [[ "${SKIP_BUILD}" != "true" ]]; then
  echo "==> Building and pushing Part 2 Go service & bench-driver images to ${IMAGE_REGISTRY} (tag=${IMAGE_TAG})"
  require_cmd docker
  (
    cd "${REPO_ROOT}"
    docker build -f demos/cross-plane-disaggregated-agent/exec-actor/Dockerfile -t "${EXEC_ACTOR_IMAGE}" .
    docker build -f demos/cross-plane-disaggregated-agent/tool-executor/Dockerfile -t "${TOOL_EXECUTOR_IMAGE}" .
    docker build -f demos/cross-plane-disaggregated-agent/infer-gateway/Dockerfile -t "${INFER_GATEWAY_IMAGE}" .
    docker build -f demos/cross-plane-disaggregated-agent/bench/Dockerfile -t "${BENCH_DRIVER_IMAGE}" .
    docker push "${EXEC_ACTOR_IMAGE}"
    docker push "${TOOL_EXECUTOR_IMAGE}"
    docker push "${INFER_GATEWAY_IMAGE}"
    docker push "${BENCH_DRIVER_IMAGE}"
  )
else
  echo "==> Skipping Part 2 image build/push (--skip-build)"
fi

if [[ "${OVERLAY_ONLY}" != "true" ]]; then
  if [[ ! -x "${BASE_DIR}/deploy/deploy.sh" ]]; then
    echo "ERROR: base demo not found at ${BASE_DIR}. Pass --base-dir <path> or --overlay-only." >&2
    exit 1
  fi
  echo "==> [1/4] Deploying Part 1 base Topology 2 stack from ${BASE_DIR} (frontend=${FRONTEND})"
  invoke_base --frontend "${FRONTEND}" "${BASE_FLAGS[@]}"
else
  echo "==> [1/4] Deploying Part 2 overlay only (--overlay-only); ensuring namespace ${NAMESPACE}"
  "${KCTL[@]}" create namespace "${NAMESPACE}" --dry-run=client -o yaml | "${KCTL[@]}" apply -f -
  "${KCTL[@]}" label namespace "${NAMESPACE}" ate.dev/api-access=true --overwrite
fi

echo "==> [2/4] Syncing TraceLab replay dataset ConfigMap in ${NAMESPACE}"
sync_tracelab_configmap "${NAMESPACE}" "${TRACELAB_DATASET_FILE}" "${KCTL[@]}"

echo "==> [3/4] Deploying topo2-gvisor-pool, topo2-stateless-pool (O3), and bench-driver"
render_template "${SCRIPT_DIR}/00-pools-and-bench-driver.yaml" "${VARS}" | "${KCTL[@]}" apply -f -

if [[ "${PATCH_ATENET_ROUTER}" == "true" ]]; then
  require_cmd python3
  python3 - "${KUBE_CONTEXT}" "${NAMESPACE}" <<'PY'
import json, subprocess, sys

ctx, ns = sys.argv[1], sys.argv[2]
needed = [
    f"spiffe://cluster.local/ns/{ns}/sa/tool-executor",
    f"spiffe://cluster.local/ns/{ns}/sa/bench-driver",
]
base_cmd = ["kubectl"] + ([f"--context={ctx}"] if ctx else [])
raw = subprocess.check_output(
    base_cmd + ["-n", "ate-system", "get", "deploy", "atenet-router", "-o", "json"],
    text=True,
)
dep = json.loads(raw)
args = dep["spec"]["template"]["spec"]["containers"][0]["args"]
changed = False
for i, a in enumerate(args):
    if a.startswith("--ingress-allowed-spiffe-ids="):
        cur = [x.strip() for x in a.split("=", 1)[1].split(",") if x.strip()]
        for spiffe in needed:
            if spiffe not in cur:
                cur.append(spiffe)
                changed = True
        args[i] = "--ingress-allowed-spiffe-ids=" + ",".join(cur)
        break
if changed:
    patch = json.dumps([{"op": "replace", "path": "/spec/template/spec/containers/0/args", "value": args}])
    subprocess.check_call(base_cmd + ["-n", "ate-system", "patch", "deploy", "atenet-router", "--type=json", "-p", patch])
    subprocess.check_call(base_cmd + ["-n", "ate-system", "rollout", "status", "deploy/atenet-router", "--timeout=120s"])
PY
else
  echo "==> Skipping direct ate-system/deploy/atenet-router patch (configure SPIFFE allowlist via upstream 'ate-setup --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/${NAMESPACE}/sa/tool-executor,spiffe://cluster.local/ns/${NAMESPACE}/sa/bench-driver' or pass --patch-atenet-router)."
fi

echo "==> [4/4] Registering atespace/ActorTemplate and deploying infer-gateway, tool-executor, and xplane (O1-O4)"
if command -v "${KUBECTL_ATE}" >/dev/null 2>&1 || [[ -x "${KUBECTL_ATE}" ]]; then
  KATE=("${KUBECTL_ATE}")
  if [[ -n "${KUBE_CONTEXT}" ]]; then
    KATE+=(--context="${KUBE_CONTEXT}")
  fi
  "${KATE[@]}" get atespace "${ATESPACE}" >/dev/null 2>&1 || "${KATE[@]}" create atespace "${ATESPACE}"
  TMP_ATE_DIR="$(mktemp -d)"
  cat > "${TMP_ATE_DIR}/access-policy.yaml" <<EOF
metadata:
  name: default
bindings:
  - role: editor
    members:
      - user:system:serviceaccount:${NAMESPACE}:xplane
      - user:system:serviceaccount:${NAMESPACE}:tool-executor
      - user:system:serviceaccount:${NAMESPACE}:bench-driver
EOF
  "${KATE[@]}" delete access-policy -a "${ATESPACE}" >/dev/null 2>&1 || true
  "${KATE[@]}" create access-policy -a "${ATESPACE}" -f "${TMP_ATE_DIR}/access-policy.yaml"

  ACTOR_TEMPLATE_IMAGE="${EXEC_ACTOR_IMAGE}"
  if [[ "${ACTOR_TEMPLATE_IMAGE}" != *@sha256:* ]] && command -v docker >/dev/null 2>&1; then
    RESOLVED_DIGEST="$(docker inspect --format='{{index .RepoDigests 0}}' "${ACTOR_TEMPLATE_IMAGE}" 2>/dev/null || true)"
    if [[ "${RESOLVED_DIGEST}" == *@sha256:* ]]; then
      ACTOR_TEMPLATE_IMAGE="${RESOLVED_DIGEST}"
    fi
  fi
  cat > "${TMP_ATE_DIR}/actor-template.json" <<EOF
{
  "metadata": {"atespace": "${ATESPACE}", "name": "${ACTOR_TEMPLATE}"},
  "workerSelector": {"matchLabels": {"workload": "${ATESPACE}"}},
  "containers": [{
    "name": "exec-actor",
    "image": "${ACTOR_TEMPLATE_IMAGE}",
    "env": [
      {"name": "EXEC_ACTOR_ADDR", "value": ":80"},
      {"name": "EXEC_ACTOR_READY_ADDR", "value": ":8081"},
      {"name": "EXEC_ACTOR_MODE", "value": "actor"},
      {"name": "WORKSPACE_DIR", "value": "/workspace"}
    ],
    "wakeupProbe": {
      "httpGet": {"path": "/ready", "port": 8081},
      "timeoutSeconds": 30
    }
  }],
  "resources": {"limits": {"cpuMillicores": 2000, "memoryBytes": 4294967296}},
  "snapshotConfig": {
    "preferredFidelity": "SNAPSHOT_FIDELITY_MEMORY",
    "goldenSnapshotConfig": {"mode": "GOLDEN_SNAPSHOT_MODE_ENABLED"}
  }
}
EOF
  if "${KATE[@]}" get actor-template -a "${ATESPACE}" "${ACTOR_TEMPLATE}" >/dev/null 2>&1; then
    echo "    [ok] ActorTemplate ${ATESPACE}/${ACTOR_TEMPLATE} already registered"
  else
    "${KATE[@]}" create actor-template -f "${TMP_ATE_DIR}/actor-template.json"
  fi
  rm -rf "${TMP_ATE_DIR}"
else
  echo "WARNING: kubectl-ate not found; skipping atespace/${ATESPACE} and ActorTemplate/${ACTOR_TEMPLATE} registration" >&2
fi

render_template "${SCRIPT_DIR}/01-xplane-o1-o4-overlay.yaml" "${VARS}" | "${KCTL[@]}" apply -f -

"${KCTL[@]}" -n "${NAMESPACE}" rollout status deployment/topo2-stateless-pool --timeout=120s
"${KCTL[@]}" -n "${NAMESPACE}" rollout status deployment/infer-gateway --timeout=180s
"${KCTL[@]}" -n "${NAMESPACE}" rollout status deployment/tool-executor --timeout=180s
"${KCTL[@]}" -n "${NAMESPACE}" rollout status deployment/xplane --timeout=180s
"${KCTL[@]}" -n "${NAMESPACE}" rollout status deployment/bench-driver --timeout=180s

echo "==> Part 2 cross-plane services and O1-O4 overlay deployed (xplane=http://xplane.${NAMESPACE}.svc.cluster.local:8080). Run the live capacity sweep with:"
echo "    make -C demos/cross-plane-disaggregated-agent benchmark"
