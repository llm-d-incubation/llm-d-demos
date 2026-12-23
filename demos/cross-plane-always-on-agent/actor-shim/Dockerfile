# SPDX-License-Identifier: Apache-2.0
# Minimal read-only OCI image volume packaging `cpo_retry_hook.py` and
# `sitecustomize.py` for `/opt/cpo-shim` in Agent Substrate / AX ActorTemplates
# (`hermes-ax` and `opencode-ax`). Files are world-readable (0644) because
# `ax-runner` drops pushed tasks to UID/GID 1000.
FROM scratch
COPY --chmod=0644 cpo_retry_hook.py /cpo_retry_hook.py
COPY --chmod=0644 sitecustomize.py /sitecustomize.py
