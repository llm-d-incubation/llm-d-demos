#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Shared shell helpers for Agent Substrate demos (`demos/*`).
# Intended to be sourced by demo deploy scripts (do not execute directly).

if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  echo "ERROR: shared/deploy/lib.sh must be sourced, not executed directly." >&2
  exit 1
fi

# trim_ws <value>
# Prints <value> with leading and trailing ASCII whitespace removed.
trim_ws() {
  local s="$1"
  s="${s#"${s%%[![:space:]]*}"}"
  s="${s%"${s##*[![:space:]]}"}"
  printf '%s' "${s}"
}

# require_cmd <cmd>...
# Fails hard if any listed command is missing from PATH (or not executable when a path).
require_cmd() {
  local cmd
  for cmd in "$@"; do
    if [[ "${cmd}" == */* ]]; then
      if [[ ! -x "${cmd}" ]]; then
        echo "ERROR: required command '${cmd}' is not executable" >&2
        exit 1
      fi
    elif ! command -v "${cmd}" >/dev/null 2>&1; then
      echo "ERROR: required command '${cmd}' not found in PATH" >&2
      exit 1
    fi
  done
}

# normalize_image_registry [default_registry]
# Unifies IMAGE_REGISTRY and IMAGE_REPO (accepting either as an alias) and
# exports both. Falls back to [default_registry] (or placeholder registry)
# when both are unset/whitespace.
normalize_image_registry() {
  local default_reg="${1:-your-registry.example.com/your-project/llmd-demos}"
  local reg repo
  reg="$(trim_ws "${IMAGE_REGISTRY:-}")"
  repo="$(trim_ws "${IMAGE_REPO:-}")"

  if [[ -n "${reg}" && -n "${repo}" && "${reg}" != "${repo}" ]]; then
    echo "ERROR: IMAGE_REGISTRY ('${reg}') and IMAGE_REPO ('${repo}') are both set with conflicting values" >&2
    exit 1
  fi

  local resolved="${reg:-${repo:-${default_reg}}}"
  if [[ -z "${resolved}" ]]; then
    echo "ERROR: image registry must not be empty" >&2
    exit 1
  fi

  IMAGE_REGISTRY="${resolved}"
  IMAGE_REPO="${resolved}"
  export IMAGE_REGISTRY IMAGE_REPO
}

# require_frontend [frontend_value] [usage_fn]
# Enforces explicit FRONTEND selection in {adk-web, kagent, librechat} with zero
# default. Prints an error and optional usage_fn (defaults to `usage` if defined)
# then exits 1 when unset, whitespace, or unsupported.
require_frontend() {
  local value="${1:-${FRONTEND:-}}"
  local usage_fn="${2:-usage}"
  value="$(trim_ws "${value}")"

  if [[ -z "${value}" ]]; then
    echo "ERROR: FRONTEND is required (set --frontend <adk-web|kagent|librechat> or FRONTEND=<...>)" >&2
    if declare -F "${usage_fn}" >/dev/null 2>&1; then
      "${usage_fn}" >&2
    fi
    exit 1
  fi

  case "${value}" in
    adk-web|kagent|librechat)
      FRONTEND="${value}"
      export FRONTEND
      ;;
    *)
      echo "ERROR: unsupported FRONTEND '${value}' (supported: adk-web, kagent, librechat)" >&2
      if declare -F "${usage_fn}" >/dev/null 2>&1; then
        "${usage_fn}" >&2
      fi
      exit 1
      ;;
  esac
}

# render_template <src_file> [vars_list]
# Substitutes ${VAR} placeholders using envsubst (with Python fallback) and
# fails hard if any ${VAR} token remains unresolved after rendering.
render_template() {
  local src="${1:-}"
  local vars="${2:-}"
  if [[ -z "$(trim_ws "${src}")" || ! -f "${src}" ]]; then
    echo "ERROR: template file not found: '${src}'" >&2
    exit 1
  fi

  local rendered
  if command -v envsubst >/dev/null 2>&1; then
    if [[ -n "${vars}" ]]; then
      rendered="$(envsubst "${vars}" < "${src}")"
    else
      rendered="$(envsubst < "${src}")"
    fi
  else
    require_cmd python3
    rendered="$(python3 - "${src}" "${vars}" <<'PY'
import os
import re
import sys

src_path, vars_spec = sys.argv[1], sys.argv[2]
with open(src_path, encoding="utf-8") as fh:
    text = fh.read()

allowed = None
if vars_spec.strip():
    allowed = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", vars_spec))

def replace(match: re.Match[str]) -> str:
    name = match.group(1)
    if allowed is not None and name not in allowed:
        return match.group(0)
    return os.environ.get(name, match.group(0))

sys.stdout.write(re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", replace, text))
PY
)"
  fi

  if grep -qE '\$\{[A-Za-z_][A-Za-z0-9_]*\}' <<< "${rendered}"; then
    echo "ERROR: unresolved template variable(s) in $(basename "${src}"):" >&2
    grep -nE '\$\{[A-Za-z_][A-Za-z0-9_]*\}' <<< "${rendered}" >&2
    exit 1
  fi

  printf '%s\n' "${rendered}"
}

# install_kagent_helm [--namespace <ns>] [--version <ver>] [--kube-context <ctx>] [--timeout <dur>] [-f <values.yaml>]...
# Installs kagent CRDs (when absent) and the kagent Helm release using layered
# values files. Defaults namespace to KAGENT_NAMESPACE (or 'kagent'), version to
# KAGENT_VERSION (or '0.10.7'), and context to KUBE_CONTEXT.
install_kagent_helm() {
  local ns="${KAGENT_NAMESPACE:-kagent}"
  local version="${KAGENT_VERSION:-0.10.7}"
  local kube_ctx="${KUBE_CONTEXT:-}"
  local timeout="5m"
  local values_args=()

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --namespace|-n)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
          echo "ERROR: $1 requires a non-empty namespace" >&2
          exit 1
        fi
        ns="$2"
        shift 2
        ;;
      --version)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
          echo "ERROR: --version requires a non-empty chart version" >&2
          exit 1
        fi
        version="$2"
        shift 2
        ;;
      --kube-context)
        kube_ctx="${2:-}"
        shift 2
        ;;
      --timeout)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
          echo "ERROR: --timeout requires a duration" >&2
          exit 1
        fi
        timeout="$2"
        shift 2
        ;;
      -f|--values)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" || ! -f "$2" ]]; then
          echo "ERROR: values file not found: '${2:-}'" >&2
          exit 1
        fi
        values_args+=(-f "$2")
        shift 2
        ;;
      *)
        echo "ERROR: install_kagent_helm: unknown argument '$1'" >&2
        exit 1
        ;;
    esac
  done

  require_cmd kubectl helm

  local kctl=(kubectl)
  local helm_ctx=()
  if [[ -n "$(trim_ws "${kube_ctx}")" ]]; then
    kctl+=(--context="${kube_ctx}")
    helm_ctx+=(--kube-context "${kube_ctx}")
  fi

  if ! "${kctl[@]}" get crd agents.kagent.dev >/dev/null 2>&1; then
    echo "==> Installing kagent-crds ${version} into ${ns}..."
    helm "${helm_ctx[@]}" upgrade --install kagent-crds \
      oci://ghcr.io/kagent-dev/kagent/helm/kagent-crds \
      --version "${version}" \
      --namespace "${ns}" \
      --create-namespace
  else
    "${kctl[@]}" create namespace "${ns}" --dry-run=client -o yaml | "${kctl[@]}" apply -f -
  fi

  echo "==> Installing kagent ${version} into namespace ${ns}..."
  helm "${helm_ctx[@]}" upgrade --install kagent \
    oci://ghcr.io/kagent-dev/kagent/helm/kagent \
    --version "${version}" \
    --namespace "${ns}" \
    --create-namespace \
    "${values_args[@]}" \
    --wait --timeout "${timeout}"
}

# uninstall_kagent_helm [--namespace <ns>] [--kube-context <ctx>]
# Idempotently uninstalls the kagent Helm release from the target namespace.
uninstall_kagent_helm() {
  local ns="${KAGENT_NAMESPACE:-kagent}"
  local kube_ctx="${KUBE_CONTEXT:-}"

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --namespace|-n)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
          echo "ERROR: $1 requires a non-empty namespace" >&2
          exit 1
        fi
        ns="$2"
        shift 2
        ;;
      --kube-context)
        kube_ctx="${2:-}"
        shift 2
        ;;
      *)
        echo "ERROR: uninstall_kagent_helm: unknown argument '$1'" >&2
        exit 1
        ;;
    esac
  done

  if ! command -v helm >/dev/null 2>&1; then
    return 0
  fi

  local helm_args=(--namespace "${ns}")
  if [[ -n "$(trim_ws "${kube_ctx}")" ]]; then
    helm_args+=(--kube-context "${kube_ctx}")
  fi
  helm "${helm_args[@]}" uninstall kagent >/dev/null 2>&1 || true
}

# sync_tracelab_configmap <namespace> <dataset_file> [kubectl_cmd...]
# Gzips a local TraceLab JSONL dataset (or copies a .gz file), enforces the
# <= 700000 byte etcd ConfigMap limit, and applies ConfigMap/tracelab-replay-dataset.
# Fails hard when neither a non-empty local file nor an existing ConfigMap exists.
sync_tracelab_configmap() {
  if [[ $# -lt 2 ]]; then
    echo "ERROR: usage: sync_tracelab_configmap <namespace> <dataset_file> [kubectl_cmd...]" >&2
    exit 1
  fi
  local ns
  local dataset_file
  ns="$(trim_ws "$1")"
  dataset_file="$(trim_ws "$2")"
  shift 2

  if [[ -z "${ns}" ]]; then
    echo "ERROR: sync_tracelab_configmap: namespace must not be empty" >&2
    exit 1
  fi

  local kctl=("$@")
  if [[ ${#kctl[@]} -eq 0 ]]; then
    kctl=(kubectl)
  fi
  require_cmd "${kctl[0]}" gzip

  if [[ -n "${dataset_file}" && -f "${dataset_file}" ]]; then
    if [[ ! -s "${dataset_file}" ]]; then
      echo "ERROR: TraceLab dataset '${dataset_file}' is empty (0 bytes)" >&2
      exit 1
    fi
    local tmp_gz_dir gz_file gz_bytes
    tmp_gz_dir="$(mktemp -d)"
    gz_file="${tmp_gz_dir}/replay_sessions.jsonl.gz"

    if [[ "${dataset_file}" == *.gz ]]; then
      cp "${dataset_file}" "${gz_file}"
    else
      gzip -c -9 "${dataset_file}" > "${gz_file}"
    fi

    gz_bytes="$(wc -c < "${gz_file}" | tr -d '[:space:]')"
    if (( gz_bytes > 700000 )); then
      rm -rf "${tmp_gz_dir}"
      echo "ERROR: compressed TraceLab dataset (${gz_bytes} bytes) exceeds 700000 byte Kubernetes ConfigMap limit" >&2
      exit 1
    fi

    echo "==> Syncing ConfigMap tracelab-replay-dataset (${gz_bytes} bytes) from ${dataset_file}"
    if ! "${kctl[@]}" -n "${ns}" create configmap tracelab-replay-dataset \
      --from-file=replay_sessions.jsonl.gz="${gz_file}" \
      --dry-run=client -o yaml | "${kctl[@]}" apply -f -; then
      rm -rf "${tmp_gz_dir}"
      exit 1
    fi
    rm -rf "${tmp_gz_dir}"
    return 0
  fi

  if "${kctl[@]}" -n "${ns}" get configmap tracelab-replay-dataset >/dev/null 2>&1; then
    echo "==> Using existing ConfigMap tracelab-replay-dataset in ${ns}"
    return 0
  fi

  echo "ERROR: TraceLab dataset '${dataset_file}' not found locally and ConfigMap 'tracelab-replay-dataset' does not exist in '${ns}'." >&2
  echo "       Set TRACELAB_DATASET_FILE=/path/to/replay_sessions.jsonl (or pre-create the ConfigMap)." >&2
  exit 1
}

# validate_ai_gateway [gateway_value] [usage_fn]
# Enforces AI_GATEWAY in {none, kong, litellm}. Fails fast on empty, whitespace,
# or unsupported values. Exports AI_GATEWAY on success.
validate_ai_gateway() {
  local value="${1:-${AI_GATEWAY:-}}"
  local usage_fn="${2:-usage}"
  value="$(trim_ws "${value}")"

  if [[ -z "${value}" ]]; then
    echo "ERROR: AI_GATEWAY must not be empty (supported: none, kong, litellm)" >&2
    if declare -F "${usage_fn}" >/dev/null 2>&1; then
      "${usage_fn}" >&2
    fi
    exit 1
  fi

  case "${value}" in
    none|kong|litellm)
      AI_GATEWAY="${value}"
      export AI_GATEWAY
      ;;
    *)
      echo "ERROR: unsupported AI_GATEWAY '${value}' (supported: none, kong, litellm)" >&2
      if declare -F "${usage_fn}" >/dev/null 2>&1; then
        "${usage_fn}" >&2
      fi
      exit 1
      ;;
  esac
}

# ai_gateway_host <gw> <gw_ns> <llmd_ns>
# Prints the in-cluster Service hostname for the selected inference target.
ai_gateway_host() {
  if [[ $# -lt 3 ]]; then
    echo "ERROR: usage: ai_gateway_host <none|kong|litellm> <gw_ns> <llmd_ns>" >&2
    exit 1
  fi
  local gw gw_ns llmd_ns
  gw="$(trim_ws "$1")"
  gw_ns="$(trim_ws "$2")"
  llmd_ns="$(trim_ws "$3")"

  validate_ai_gateway "${gw}" ""
  case "${gw}" in
    none)
      if [[ -z "${llmd_ns}" ]]; then
        echo "ERROR: ai_gateway_host: llmd_ns must not be empty when gw=none" >&2
        exit 1
      fi
      printf 'agent-substrate-epp.%s.svc.cluster.local' "${llmd_ns}"
      ;;
    kong)
      if [[ -z "${gw_ns}" ]]; then
        echo "ERROR: ai_gateway_host: gw_ns must not be empty when gw=kong" >&2
        exit 1
      fi
      printf 'kong-gateway-proxy.%s.svc.cluster.local' "${gw_ns}"
      ;;
    litellm)
      if [[ -z "${gw_ns}" ]]; then
        echo "ERROR: ai_gateway_host: gw_ns must not be empty when gw=litellm" >&2
        exit 1
      fi
      printf 'litellm.%s.svc.cluster.local' "${gw_ns}"
      ;;
  esac
}

# ai_gateway_port <gw>
# Prints the Service port for the selected inference target (80 or 4000).
ai_gateway_port() {
  if [[ $# -lt 1 ]]; then
    echo "ERROR: usage: ai_gateway_port <none|kong|litellm>" >&2
    exit 1
  fi
  local gw
  gw="$(trim_ws "$1")"
  validate_ai_gateway "${gw}" ""
  case "${gw}" in
    none|kong)
      printf '80'
      ;;
    litellm)
      printf '4000'
      ;;
  esac
}

# ai_gateway_upstream_url <gw> <gw_ns> <llmd_ns>
# Prints the canonical OpenAI-compatible /v1 base URL for the selected AI gateway
# (or direct agent-substrate-epp when gw=none).
ai_gateway_upstream_url() {
  if [[ $# -lt 3 ]]; then
    echo "ERROR: usage: ai_gateway_upstream_url <none|kong|litellm> <gw_ns> <llmd_ns>" >&2
    exit 1
  fi
  local host port
  host="$(ai_gateway_host "$1" "$2" "$3")" || exit 1
  port="$(ai_gateway_port "$1")" || exit 1
  printf 'http://%s:%s/v1' "${host}" "${port}"
}

# deploy_ai_gateway [--gateway <kong|litellm>] [--namespace <ns>] [--llmd-namespace <ns>] [--model <name>] [--api-key <key>] [--db-password <pass>] [--kube-context <ctx>] [--dry-run]
# Idempotently installs Kong AI Gateway (kong/ingress v0.24.0) or LiteLLM Proxy
# (litellm-helm 1.94.1 + PostgreSQL 16 + Redis 7.4-alpine) in front of llm-d.
deploy_ai_gateway() {
  local gw="${AI_GATEWAY:-}"
  local gw_ns="${AI_GATEWAY_NAMESPACE:-ai-gateway}"
  local llmd_ns="${LLMD_NAMESPACE:-llm-d-agent-substrate}"
  local model="${MODEL_NAME:-Qwen/Qwen3-32B}"
  local api_key="${AI_GATEWAY_API_KEY:-}"
  local db_user="${LITELLM_DB_USER:-litellm}"
  local db_password="${LITELLM_DB_PASSWORD:-}"
  local kube_ctx="${KUBE_CONTEXT:-}"
  local dry_run="false"

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --gateway)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
          echo "ERROR: --gateway requires a value (kong|litellm)" >&2
          exit 1
        fi
        gw="$2"
        shift 2
        ;;
      --namespace|-n)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
          echo "ERROR: $1 requires a non-empty namespace" >&2
          exit 1
        fi
        gw_ns="$2"
        shift 2
        ;;
      --llmd-namespace)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
          echo "ERROR: --llmd-namespace requires a non-empty namespace" >&2
          exit 1
        fi
        llmd_ns="$2"
        shift 2
        ;;
      --model)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
          echo "ERROR: --model requires a non-empty model name" >&2
          exit 1
        fi
        model="$2"
        shift 2
        ;;
      --api-key)
        api_key="${2:-}"
        shift 2
        ;;
      --db-password)
        db_password="${2:-}"
        shift 2
        ;;
      --kube-context)
        kube_ctx="${2:-}"
        shift 2
        ;;
      --dry-run)
        dry_run="true"
        shift
        ;;
      *)
        echo "ERROR: deploy_ai_gateway: unknown argument '$1'" >&2
        exit 1
        ;;
    esac
  done

  gw="$(trim_ws "${gw}")"
  gw_ns="$(trim_ws "${gw_ns}")"
  llmd_ns="$(trim_ws "${llmd_ns}")"
  model="$(trim_ws "${model}")"
  api_key="$(trim_ws "${api_key}")"
  db_password="$(trim_ws "${db_password}")"

  case "${gw}" in
    kong|litellm)
      ;;
    *)
      echo "ERROR: deploy_ai_gateway requires --gateway kong|litellm (got '${gw}')" >&2
      exit 1
      ;;
  esac

  local shared_dir
  shared_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  local gw_vars='${AI_GATEWAY_NAMESPACE} ${LLMD_NAMESPACE} ${MODEL_NAME} ${AI_GATEWAY_API_KEY}'

  if [[ "${dry_run}" == "true" ]]; then
    if [[ "${gw}" == "kong" ]]; then
      if [[ -z "${api_key}" ]]; then
        echo "ERROR: deploy_ai_gateway --gateway kong requires --api-key or AI_GATEWAY_API_KEY" >&2
        exit 1
      fi
      (
        export AI_GATEWAY_NAMESPACE="${gw_ns}" LLMD_NAMESPACE="${llmd_ns}" MODEL_NAME="${model}" AI_GATEWAY_API_KEY="${api_key}"
        render_template "${shared_dir}/ai-gateway/kong/gateway.yaml" "${gw_vars}"
        echo "---"
        render_template "${shared_dir}/ai-gateway/kong/ai-proxy.yaml" "${gw_vars}"
        echo "---"
        render_template "${shared_dir}/ai-gateway/kong/auth-and-ratelimit.yaml" "${gw_vars}"
        echo "---"
        render_template "${shared_dir}/ai-gateway/kong/httproute.yaml" "${gw_vars}"
      )
    else
      (
        export AI_GATEWAY_NAMESPACE="${gw_ns}" LLMD_NAMESPACE="${llmd_ns}" MODEL_NAME="${model}"
        render_template "${shared_dir}/ai-gateway/litellm/postgres.yaml" '${AI_GATEWAY_NAMESPACE}'
        echo "---"
        render_template "${shared_dir}/ai-gateway/litellm/redis.yaml" '${AI_GATEWAY_NAMESPACE}'
        echo "---"
        render_template "${shared_dir}/ai-gateway/litellm/values.yaml" '${AI_GATEWAY_NAMESPACE} ${LLMD_NAMESPACE} ${MODEL_NAME}'
      )
    fi
    return 0
  fi

  require_cmd kubectl helm
  local kctl=(kubectl)
  local helm_ctx=()
  if [[ -n "$(trim_ws "${kube_ctx}")" ]]; then
    kctl+=(--context="${kube_ctx}")
    helm_ctx+=(--kube-context "${kube_ctx}")
  fi

  "${kctl[@]}" create namespace "${gw_ns}" --dry-run=client -o yaml | "${kctl[@]}" apply -f -

  if [[ "${gw}" == "kong" ]]; then
    if [[ -z "${api_key}" ]]; then
      echo "ERROR: deploy_ai_gateway --gateway kong requires --api-key or AI_GATEWAY_API_KEY" >&2
      exit 1
    fi
    if ! "${kctl[@]}" get crd gateways.gateway.networking.k8s.io httproutes.gateway.networking.k8s.io >/dev/null 2>&1; then
      echo "==> Installing Kubernetes Gateway API v1.2.1 CRDs..."
      "${kctl[@]}" apply -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.2.1/standard-install.yaml
    fi
    echo "==> Installing Kong AI Gateway (kong/ingress v0.24.0) into namespace ${gw_ns}..."
    helm repo add kong https://charts.konghq.com >/dev/null 2>&1 || true
    helm repo update kong >/dev/null
    helm "${helm_ctx[@]}" upgrade --install kong kong/ingress \
      --version 0.24.0 \
      --namespace "${gw_ns}" \
      --create-namespace \
      -f "${shared_dir}/ai-gateway/kong/values.yaml" \
      --wait --timeout 5m

    echo "==> Applying Kong Gateway, ai-proxy, auth/rate-limiting, and HTTPRoutes in ${gw_ns}..."
    (
      export AI_GATEWAY_NAMESPACE="${gw_ns}" LLMD_NAMESPACE="${llmd_ns}" MODEL_NAME="${model}" AI_GATEWAY_API_KEY="${api_key}"
      render_template "${shared_dir}/ai-gateway/kong/gateway.yaml" "${gw_vars}" | "${kctl[@]}" apply -f -
      render_template "${shared_dir}/ai-gateway/kong/ai-proxy.yaml" "${gw_vars}" | "${kctl[@]}" apply -f -
      render_template "${shared_dir}/ai-gateway/kong/auth-and-ratelimit.yaml" "${gw_vars}" | "${kctl[@]}" apply -f -
      render_template "${shared_dir}/ai-gateway/kong/httproute.yaml" "${gw_vars}" | "${kctl[@]}" apply -f -
    )
    return 0
  fi

  # LiteLLM Proxy deployment path
  if ! "${kctl[@]}" -n "${gw_ns}" get secret litellm-secrets >/dev/null 2>&1; then
    if [[ -z "${api_key}" || -z "${db_password}" ]]; then
      echo "ERROR: Secret/litellm-secrets does not exist in '${gw_ns}'. Set AI_GATEWAY_API_KEY (master-key) and LITELLM_DB_PASSWORD (db-password), or pre-create Secret/litellm-secrets." >&2
      exit 1
    fi
    echo "==> Creating Secret/litellm-secrets in namespace ${gw_ns}..."
    "${kctl[@]}" -n "${gw_ns}" create secret generic litellm-secrets \
      --from-literal=master-key="${api_key}" \
      --from-literal=db-user="${db_user}" \
      --from-literal=db-password="${db_password}"
  fi

  echo "==> Applying standalone PostgreSQL 16 and Redis 7.4-alpine in namespace ${gw_ns}..."
  (
    export AI_GATEWAY_NAMESPACE="${gw_ns}"
    render_template "${shared_dir}/ai-gateway/litellm/postgres.yaml" '${AI_GATEWAY_NAMESPACE}' | "${kctl[@]}" apply -f -
    render_template "${shared_dir}/ai-gateway/litellm/redis.yaml" '${AI_GATEWAY_NAMESPACE}' | "${kctl[@]}" apply -f -
  )
  "${kctl[@]}" -n "${gw_ns}" rollout status statefulset/postgres --timeout=180s
  "${kctl[@]}" -n "${gw_ns}" rollout status deployment/redis --timeout=120s

  local tmp_values
  tmp_values="$(mktemp -t litellm-values-XXXXXX.yaml)"
  if ! (
    export AI_GATEWAY_NAMESPACE="${gw_ns}" LLMD_NAMESPACE="${llmd_ns}" MODEL_NAME="${model}"
    render_template "${shared_dir}/ai-gateway/litellm/values.yaml" '${AI_GATEWAY_NAMESPACE} ${LLMD_NAMESPACE} ${MODEL_NAME}' > "${tmp_values}"
  ); then
    rm -f "${tmp_values}"
    exit 1
  fi

  echo "==> Installing LiteLLM Proxy (litellm-helm 1.94.1) into namespace ${gw_ns}..."
  if ! helm "${helm_ctx[@]}" upgrade --install litellm \
    oci://ghcr.io/berriai/litellm-helm \
    --version 1.94.1 \
    --namespace "${gw_ns}" \
    --create-namespace \
    -f "${tmp_values}" \
    --wait --timeout 5m; then
    rm -f "${tmp_values}"
    exit 1
  fi
  rm -f "${tmp_values}"
}

# teardown_ai_gateway [--gateway <none|kong|litellm>] [--namespace <ns>] [--llmd-namespace <ns>] [--model <name>] [--kube-context <ctx>]
# Idempotently removes Kong AI Gateway or LiteLLM Proxy resources.
teardown_ai_gateway() {
  local gw="${AI_GATEWAY:-}"
  local gw_ns="${AI_GATEWAY_NAMESPACE:-ai-gateway}"
  local llmd_ns="${LLMD_NAMESPACE:-llm-d-agent-substrate}"
  local model="${MODEL_NAME:-Qwen/Qwen3-32B}"
  local kube_ctx="${KUBE_CONTEXT:-}"

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --gateway)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
          echo "ERROR: --gateway requires a value (none|kong|litellm)" >&2
          exit 1
        fi
        gw="$2"
        shift 2
        ;;
      --namespace|-n)
        if [[ $# -lt 2 || -z "$(trim_ws "${2:-}")" ]]; then
          echo "ERROR: $1 requires a non-empty namespace" >&2
          exit 1
        fi
        gw_ns="$2"
        shift 2
        ;;
      --llmd-namespace)
        llmd_ns="${2:-}"
        shift 2
        ;;
      --model)
        model="${2:-}"
        shift 2
        ;;
      --kube-context)
        kube_ctx="${2:-}"
        shift 2
        ;;
      *)
        echo "ERROR: teardown_ai_gateway: unknown argument '$1'" >&2
        exit 1
        ;;
    esac
  done

  gw="$(trim_ws "${gw}")"
  validate_ai_gateway "${gw}" ""
  if [[ "${gw}" == "none" ]]; then
    return 0
  fi

  local shared_dir
  shared_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  local kctl=(kubectl)
  local helm_args=(--namespace "${gw_ns}")
  if [[ -n "$(trim_ws "${kube_ctx}")" ]]; then
    kctl+=(--context="${kube_ctx}")
    helm_args+=(--kube-context "${kube_ctx}")
  fi

  if [[ "${gw}" == "kong" ]]; then
    echo "==> Removing Kong AI Gateway manifests and Helm release from namespace ${gw_ns}..."
    if command -v kubectl >/dev/null 2>&1; then
      (
        export AI_GATEWAY_NAMESPACE="${gw_ns}" LLMD_NAMESPACE="${llmd_ns}" MODEL_NAME="${model}" AI_GATEWAY_API_KEY="placeholder"
        local gw_vars='${AI_GATEWAY_NAMESPACE} ${LLMD_NAMESPACE} ${MODEL_NAME} ${AI_GATEWAY_API_KEY}'
        render_template "${shared_dir}/ai-gateway/kong/httproute.yaml" "${gw_vars}" | "${kctl[@]}" delete --ignore-not-found=true -f - || true
        render_template "${shared_dir}/ai-gateway/kong/auth-and-ratelimit.yaml" "${gw_vars}" | "${kctl[@]}" delete --ignore-not-found=true -f - || true
        render_template "${shared_dir}/ai-gateway/kong/ai-proxy.yaml" "${gw_vars}" | "${kctl[@]}" delete --ignore-not-found=true -f - || true
        render_template "${shared_dir}/ai-gateway/kong/gateway.yaml" "${gw_vars}" | "${kctl[@]}" delete --ignore-not-found=true -f - || true
      )
    fi
    if command -v helm >/dev/null 2>&1; then
      helm "${helm_args[@]}" uninstall kong >/dev/null 2>&1 || true
    fi
    return 0
  fi

  echo "==> Removing LiteLLM Proxy Helm release, PostgreSQL, and Redis from namespace ${gw_ns}..."
  if command -v helm >/dev/null 2>&1; then
    helm "${helm_args[@]}" uninstall litellm >/dev/null 2>&1 || true
  fi
  if command -v kubectl >/dev/null 2>&1; then
    (
      export AI_GATEWAY_NAMESPACE="${gw_ns}"
      render_template "${shared_dir}/ai-gateway/litellm/redis.yaml" '${AI_GATEWAY_NAMESPACE}' | "${kctl[@]}" delete --ignore-not-found=true -f - || true
      render_template "${shared_dir}/ai-gateway/litellm/postgres.yaml" '${AI_GATEWAY_NAMESPACE}' | "${kctl[@]}" delete --ignore-not-found=true -f - || true
    )
  fi
}
