# Upstream Prerequisites for Agent Substrate Demos

Agent Substrate demos under `demos/` do not duplicate upstream model server, router, sandbox control-plane, or cluster provisioning manifests. Deploy the upstream components first using the canonical repositories below, then apply the demo overlays.

## 1. Inference Stack (`llm-d/llm-d`)

Deploy the `agent-substrate` model server and Endpoint Picker (`llm-d-router` / EPP) from [`llm-d/llm-d/guides/agent-substrate`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate):

- **Model server:** [`guides/agent-substrate/modelserver`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/modelserver) (`Qwen/Qwen3-32B`, `OffloadingConnector` Host-DRAM KV offload).
- **Router (`EPP`):** [`guides/agent-substrate/router`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/router) (`agent-substrate.values.yaml` enabling `agent-identity`, `session-affinity-scorer`, `prefix-cache-scorer`, and `flowControl`, exposing `agent-substrate-epp` on port `80`).
- **Egress & actor manifests:** [`guides/agent-substrate/manifests`](https://github.com/llm-d/llm-d/tree/main/guides/agent-substrate/manifests) (egress proxy and interactive actor templates).

## 2. Sandbox Runtime (`agent-substrate/substrate` & `ai-on-gke/substrate-gke`)

Install the Agent Substrate control plane (`ate-api`, `atenet-router`, `atelet`, and gVisor `runsc` worker pools):

- **Core substrate:** [`agent-substrate/substrate`](https://github.com/agent-substrate/substrate) (CRDs `WorkerPool`, `SandboxConfig`, and `CSIDriverConfig`; `ate-api` resources `ActorTemplate` and `atespace`; `kubectl-ate` CLI; and actor lifecycle runtime).
- **GKE deployment & SPIFFE ingress:** [`ai-on-gke/substrate-gke`](https://github.com/ai-on-gke/substrate-gke) (cluster setup, gVisor node pools, and `ate-setup --ingress-allowed-spiffe-ids` to authorize demo service accounts against `atenet-router`). `ate-setup --ingress-allowed-spiffe-ids` replaces the entire allowlist rather than appending, so pass all existing SPIFFE IDs plus the new ones.
- **Artifact Registry pull access (`atelet`):** When pushing demo or `ate-env` images to a custom `IMAGE_REGISTRY` (such as Google Artifact Registry), grant `roles/artifactregistry.reader` on that registry to the `atelet` Workload Identity principal so `atelet` can pull `ActorTemplate` images:

  ```text
  principal://iam.googleapis.com/projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/<PROJECT_ID>.svc.id.goog/subject/ns/ate-system/sa/atelet
  ```

## 3. Native MCP Sandbox Environment (`agent-substrate/env`)

Required by Topology 2 disaggregated demos (`demos/disaggregated-coding-agent/`, `demos/cross-plane-disaggregated-agent/`) that connect frontends or cross-plane services directly to `ate-env-api` Streamable HTTP MCP:

- **Environment service:** [`agent-substrate/env`](https://github.com/agent-substrate/env) (`ate-env-api` in namespace `ate-env` on port `7777`, `ate-env` CLI, and `ate-env manifest` / `ate-env create` quickstart).
- **Building `v0.0.10` from source (`ko` + `jq`):** Tag `v0.0.10` has no prebuilt release binaries and `ghcr.io` images are not publicly pullable. Build the CLI and push `ate-env-guest`, `ate-env-api`, and `ateworker-gvisor` with `ko` from a local checkout:
  - Install `jq` before running `make install-access` (the target checks `command -v jq`).
  - Run `ATE_ENV_IMAGE_REPO="${IMAGE_REGISTRY}/ate-env" make build-cli images` to build `bin/ate-env` and record digest-pinned image refs in `bin/*.image`.
- **SPIFFE ingress allowlist:** Add `spiffe://cluster.local/ns/ate-env/sa/default` to `atenet-router`'s `--ingress-allowed-spiffe-ids` in `ate-system` (preserving existing allowlist entries) so `ate-env-api` can connect to guest actors.
- **Snapshot location (`PerTemplateSnapshotLocation=off`):** `make build-install` requires `SNAPSHOTS_BUCKET` and registers an `ActorTemplate` containing `storageLocation`, which `ate-api` rejects (`Forbidden`) unless `--preview=PerTemplateSnapshotLocation` is enabled. When `PerTemplateSnapshotLocation=off`, skip `make build-install` and instead run `make install-access` and `ATE_ENV_IMAGE_REPO="${IMAGE_REGISTRY}/ate-env" make build-cli images`, apply `./bin/ate-env manifest` (using `--api-image` and `--worker-image` from `bin/*.image`), and strip `storageLocation` from `./bin/ate-env manifest template` (for example, `grep -v '^ *storageLocation:'`) before passing it to `kubectl-ate create actor-template -f -`.

## 4. Optional AI Model Gateway (`Kong` or `LiteLLM`)

Demos support an optional AI Model Gateway in front of `agent-substrate-epp` for API key authentication, virtual keys, rate limiting, token accounting, and multi-model routing (`--ai-gateway <none|kong|litellm>`, default `none`). See [AI Model Gateway Guide](ai-gateway-guide.md) and the official upstream guides:

- **Kong AI Gateway:** [`https://llm-d.ai/docs/operations/integrations/kong`](https://llm-d.ai/docs/operations/integrations/kong) (manifests in `shared/ai-gateway/kong/`)
- **LiteLLM Proxy:** [`https://llm-d.ai/docs/operations/integrations/litellm`](https://llm-d.ai/docs/operations/integrations/litellm) (manifests in `shared/ai-gateway/litellm/`)

## 5. Shared Frontend Overrides (`kagent`)

- **`KAGENT_NAMESPACE` override:** `shared/deploy/lib.sh` (`install_kagent_helm` / `uninstall_kagent_helm`) defaults `KAGENT_NAMESPACE` to `kagent`, which collides if a `kagent` Helm release already exists in the cluster. Export `KAGENT_NAMESPACE=<dedicated-namespace>` (for example `kagent-demo`) to isolate the demo release; `shared/frontends/kagent/values-base.yaml` scopes `rbac.namespaces` to `${KAGENT_NAMESPACE}` and disables stock cluster agents to avoid cluster-scoped RBAC collisions.

## 6. Quick Checklist

1. `llm-d` model server + `agent-substrate-epp` healthy in `llm-d-agent-substrate`.
2. Optional AI Model Gateway (`kong` or `litellm`) deployed via `deploy_ai_gateway` when running with `--ai-gateway kong|litellm`.
3. Agent Substrate (`ate-api`, `atenet-router`, `atelet`) running with SPIFFE allowlist configured for demo callers (plus `spiffe://cluster.local/ns/ate-env/sa/default` for Topology 2) and `roles/artifactregistry.reader` granted to `atelet` on `IMAGE_REGISTRY`.
4. For Topology 2 demos: `ate-env-api` built from source (`make build-cli images`) and deployed in `ate-env` via `ate-env manifest` plus a filtered `ate-env manifest template` (instead of `make build-install` when `PerTemplateSnapshotLocation=off`), and target environment created via `ate-env create`.
5. `IMAGE_REGISTRY` exported (or `IMAGE_REPO` alias), `FRONTEND` explicitly selected (`adk-web`, `kagent`, or `librechat`), and `KAGENT_NAMESPACE` set when deploying `kagent` on a shared cluster before running a demo's `deploy/deploy.sh`.
